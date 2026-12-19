using System.Text;
using System.Text.Json;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

public static class Infra
{
    public static NpgsqlDataSource Db(IConfiguration cfg) => NpgsqlDataSource.Create(cfg.GetConnectionString("Db")!);
    public static IConnection Broker(IConfiguration cfg)
    {
        var f = new ConnectionFactory { HostName = cfg["Rabbit:Host"] ?? "localhost", UserName = cfg["Rabbit:User"] ?? "guest", Password = cfg["Rabbit:Password"] ?? "guest", DispatchConsumersAsync = true, AutomaticRecoveryEnabled = true };
        return f.CreateConnection();
    }
    public static void Declare(IModel channel)
    {
        channel.ExchangeDeclare("market", ExchangeType.Direct, durable: true);
        channel.ExchangeDeclare("market.dead", ExchangeType.Direct, durable: true);
        channel.QueueDeclare("payments.requests.dead", durable: true, exclusive: false, autoDelete: false);
        channel.QueueDeclare("orders.results.dead", durable: true, exclusive: false, autoDelete: false);
        channel.QueueBind("payments.requests.dead", "market.dead", "payments.requests");
        channel.QueueBind("orders.results.dead", "market.dead", "orders.results");
        // Existing durable queues created without DLX arguments must be recreated once.
        var deadLetterArgs = new Dictionary<string, object> { ["x-dead-letter-exchange"] = "market.dead" };
        channel.QueueDeclare("payments.requests", durable: true, exclusive: false, autoDelete: false, arguments: deadLetterArgs);
        channel.QueueDeclare("orders.results", durable: true, exclusive: false, autoDelete: false, arguments: deadLetterArgs);
        channel.QueueBind("payments.requests", "market", "payment.requested");
        channel.QueueBind("orders.results", "market", "payment.completed");
    }
    public static async Task Exec(NpgsqlDataSource db, string sql, CancellationToken ct = default)
    {
        await using var cmd = db.CreateCommand(sql);
        await cmd.ExecuteNonQueryAsync(ct);
    }
    public static async Task PublishPending(NpgsqlDataSource db, IConnection broker, CancellationToken ct)
    {
        using var channel = broker.CreateModel();
        Declare(channel);
        channel.ConfirmSelect();
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = (NpgsqlTransaction)await conn.BeginTransactionAsync(ct);
        await using var cmd = new NpgsqlCommand("SELECT id, routing_key, payload FROM outbox WHERE sent_at IS NULL ORDER BY id LIMIT 30 FOR UPDATE SKIP LOCKED", conn, tx);
        var rows = new List<(long id, string route, string body)>();
        await using (var r = await cmd.ExecuteReaderAsync(ct)) while (await r.ReadAsync(ct)) rows.Add((r.GetInt64(0), r.GetString(1), r.GetString(2)));
        foreach (var row in rows)
        {
            var props = channel.CreateBasicProperties();
            props.Persistent = true;
            props.MessageId = row.id.ToString();
            channel.BasicPublish("market", row.route, mandatory: true, basicProperties: props, body: Encoding.UTF8.GetBytes(row.body));
            if (!channel.WaitForConfirms(TimeSpan.FromSeconds(5))) throw new Exception("RabbitMQ publish not confirmed");
            await using var update = new NpgsqlCommand("UPDATE outbox SET sent_at=now() WHERE id=@id", conn, tx);
            update.Parameters.AddWithValue("id", row.id);
            await update.ExecuteNonQueryAsync(ct);
        }
        await tx.CommitAsync(ct);
    }
    public static async Task InsertOutbox(NpgsqlConnection conn, NpgsqlTransaction tx, string route, object message, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("INSERT INTO outbox(routing_key,payload) VALUES (@r,@p)", conn, tx);
        cmd.Parameters.AddWithValue("r", route);
        cmd.Parameters.AddWithValue("p", JsonSerializer.Serialize(message));
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
public sealed class OutboxWorker(NpgsqlDataSource db, IConfiguration cfg, ILogger<OutboxWorker> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var broker = Infra.Broker(cfg);
                while (!stoppingToken.IsCancellationRequested)
                {
                    await Infra.PublishPending(db, broker, stoppingToken);
                    await Task.Delay(350, stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
            catch (Exception ex) { log.LogError(ex, "Outbox publisher error; retrying"); await Task.Delay(2000, stoppingToken); }
        }
    }
}
