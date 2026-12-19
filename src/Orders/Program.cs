using System.Text;
using System.Text.Json;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

var builder = WebApplication.CreateBuilder(args);
var db = Infra.Db(builder.Configuration);
builder.Services.AddSingleton(db);
builder.Services.AddHostedService<OutboxWorker>();
builder.Services.AddHostedService<OrderResultWorker>();
var app = builder.Build();
await Infra.Exec(db, """
CREATE TABLE IF NOT EXISTS orders (
 id uuid PRIMARY KEY, user_id text NOT NULL, amount bigint NOT NULL CHECK(amount > 0),
 status text NOT NULL CHECK(status IN ('PENDING','PAID','FAILED')),
 reason text, created_at timestamptz NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS ix_orders_user ON orders(user_id,created_at DESC);
CREATE TABLE IF NOT EXISTS outbox(id bigserial PRIMARY KEY,routing_key text NOT NULL,payload text NOT NULL,sent_at timestamptz);
CREATE TABLE IF NOT EXISTS inbox(message_id text PRIMARY KEY,processed_at timestamptz NOT NULL DEFAULT now());
""");
app.MapGet("/health", () => Results.Ok(new { status = "ok" }));
app.MapPost("/api/orders", async (CreateOrder req, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(req.UserId) || req.Amount <= 0) return Results.BadRequest(new { error = "userId and positive amount are required (minor currency units)" });
    var id = Guid.NewGuid();
    await using var conn = await db.OpenConnectionAsync(ct);
    await using var tx = (NpgsqlTransaction)await conn.BeginTransactionAsync(ct);
    await using (var cmd = new NpgsqlCommand("INSERT INTO orders(id,user_id,amount,status) VALUES (@id,@u,@a,'PENDING')", conn, tx))
    {
        cmd.Parameters.AddWithValue("id", id);
        cmd.Parameters.AddWithValue("u", req.UserId);
        cmd.Parameters.AddWithValue("a", req.Amount);
        await cmd.ExecuteNonQueryAsync(ct);
    }
    await Infra.InsertOutbox(conn, tx, "payment.requested", new PaymentRequested(id, req.UserId, req.Amount), ct);
    await tx.CommitAsync(ct);
    return Results.Accepted($"/api/orders/{id}?userId={Uri.EscapeDataString(req.UserId)}", new { id, req.UserId, req.Amount, status = "PENDING" });
});
app.MapGet("/api/orders", async (string userId, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(userId)) return Results.BadRequest(new { error = "userId is required" });
    await using var cmd = db.CreateCommand("SELECT id,user_id,amount,status,reason,created_at FROM orders WHERE user_id=@u ORDER BY created_at DESC");
    cmd.Parameters.AddWithValue("u", userId);
    var list = new List<object>();
    await using var r = await cmd.ExecuteReaderAsync(ct);
    while (await r.ReadAsync(ct)) list.Add(new { id = r.GetGuid(0), userId = r.GetString(1), amount = r.GetInt64(2), status = r.GetString(3), reason = r.IsDBNull(4) ? null : r.GetString(4), createdAt = r.GetDateTime(5) });
    return Results.Ok(list);
});
app.MapGet("/api/orders/{id:guid}", async (Guid id, string userId, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(userId)) return Results.BadRequest(new { error = "userId is required" });
    await using var cmd = db.CreateCommand("SELECT id,user_id,amount,status,reason,created_at FROM orders WHERE id=@id AND user_id=@u");
    cmd.Parameters.AddWithValue("id", id);
    cmd.Parameters.AddWithValue("u", userId);
    await using var r = await cmd.ExecuteReaderAsync(ct);
    if (!await r.ReadAsync(ct)) return Results.NotFound();
    return Results.Ok(new { id = r.GetGuid(0), userId = r.GetString(1), amount = r.GetInt64(2), status = r.GetString(3), reason = r.IsDBNull(4) ? null : r.GetString(4), createdAt = r.GetDateTime(5) });
});
app.Run();
record CreateOrder(string UserId, long Amount);
record PaymentRequested(Guid OrderId, string UserId, long Amount);
record PaymentCompleted(Guid OrderId, string UserId, string Status, string? Reason);
sealed class OrderResultWorker(NpgsqlDataSource db, IConfiguration cfg, ILogger<OrderResultWorker> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                using var broker = Infra.Broker(cfg);
                using var channel = broker.CreateModel();
                Infra.Declare(channel);
                channel.BasicQos(0, 1, false);
                var consumer = new AsyncEventingBasicConsumer(channel);
                consumer.Received += async (_, ea) =>
                {
                    try
                    {
                        var msg = JsonSerializer.Deserialize<PaymentCompleted>(ea.Body.Span)
                            ?? throw new InvalidDataException("Empty payment result");
                        if (msg.OrderId == Guid.Empty || string.IsNullOrWhiteSpace(msg.UserId) ||
                            msg.Status is not ("PAID" or "FAILED"))
                            throw new InvalidDataException("Invalid payment result");
                        await using var conn = await db.OpenConnectionAsync(ct);
                        await using var tx = (NpgsqlTransaction)await conn.BeginTransactionAsync(ct);
                        await using (var inbox = new NpgsqlCommand("INSERT INTO inbox(message_id) VALUES (@id) ON CONFLICT DO NOTHING", conn, tx))
                        {
                            inbox.Parameters.AddWithValue("id", ea.BasicProperties.MessageId ?? msg.OrderId.ToString());
                            var inserted = await inbox.ExecuteNonQueryAsync(ct);
                            if (inserted > 0)
                            {
                                await using var cmd = new NpgsqlCommand("UPDATE orders SET status=@s,reason=@r WHERE id=@id AND user_id=@u AND status='PENDING'", conn, tx);
                                cmd.Parameters.AddWithValue("s", msg.Status);
                                cmd.Parameters.AddWithValue("r", (object?)msg.Reason ?? DBNull.Value);
                                cmd.Parameters.AddWithValue("id", msg.OrderId);
                                cmd.Parameters.AddWithValue("u", msg.UserId);
                                await cmd.ExecuteNonQueryAsync(ct);
                            }
                        }
                        await tx.CommitAsync(ct);
                        channel.BasicAck(ea.DeliveryTag, false);
                    }
                    catch (Exception ex) when (ex is JsonException or InvalidDataException)
                    {
                        log.LogWarning(ex, "Invalid payment result; dead-lettering");
                        channel.BasicNack(ea.DeliveryTag, false, false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
                    catch (Exception ex) { log.LogError(ex, "Result handling failed; requeueing"); channel.BasicNack(ea.DeliveryTag, false, true); }
                };
                channel.BasicConsume("orders.results", false, consumer);
                await Task.Delay(Timeout.Infinite, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
            catch (Exception ex) { log.LogError(ex, "Result consumer reconnecting"); await Task.Delay(2000, ct); }
        }
    }
}
