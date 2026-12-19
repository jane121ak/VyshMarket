using System.Text.Json;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

var builder = WebApplication.CreateBuilder(args);
var db = Infra.Db(builder.Configuration);
builder.Services.AddSingleton(db);
builder.Services.AddHostedService<OutboxWorker>();
builder.Services.AddHostedService<PaymentRequestWorker>();
var app = builder.Build();
await Infra.Exec(db, """
CREATE TABLE IF NOT EXISTS accounts(user_id text PRIMARY KEY,balance bigint NOT NULL DEFAULT 0 CHECK(balance >= 0));
CREATE TABLE IF NOT EXISTS payment_inbox(order_id uuid PRIMARY KEY,user_id text NOT NULL,amount bigint NOT NULL,status text NOT NULL,reason text,processed_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS ledger(id bigserial PRIMARY KEY,user_id text NOT NULL,order_id uuid UNIQUE,delta bigint NOT NULL,created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS outbox(id bigserial PRIMARY KEY,routing_key text NOT NULL,payload text NOT NULL,sent_at timestamptz);
""");
app.MapGet("/health", () => Results.Ok(new { status = "ok" }));
app.MapPost("/api/accounts", async (CreateAccount req, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(req.UserId)) return Results.BadRequest(new { error = "userId is required" });
    await using var cmd = db.CreateCommand("INSERT INTO accounts(user_id) VALUES (@u) ON CONFLICT DO NOTHING");
    cmd.Parameters.AddWithValue("u", req.UserId);
    var count = await cmd.ExecuteNonQueryAsync(ct);
    return count == 0 ? Results.Conflict(new { error = "Account already exists" }) : Results.Created($"/api/accounts/{Uri.EscapeDataString(req.UserId)}", new { req.UserId, balance = 0L });
});
app.MapPost("/api/accounts/{userId}/topups", async (string userId, TopUp req, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(userId) || req.Amount <= 0) return Results.BadRequest(new { error = "Positive amount required" });
    await using var conn = await db.OpenConnectionAsync(ct);
    await using var tx = (NpgsqlTransaction)await conn.BeginTransactionAsync(ct);
    long? balance;
    await using (var cmd = new NpgsqlCommand("UPDATE accounts SET balance=balance+@a WHERE user_id=@u AND balance<=@max RETURNING balance", conn, tx))
    {
        cmd.Parameters.AddWithValue("u", userId);
        cmd.Parameters.AddWithValue("a", req.Amount);
        cmd.Parameters.AddWithValue("max", long.MaxValue - req.Amount);
        var result = await cmd.ExecuteScalarAsync(ct);
        balance = result is null ? null : (long)result;
    }
    if (balance is null)
    {
        await tx.RollbackAsync(ct);
        await using var check = db.CreateCommand("SELECT EXISTS(SELECT 1 FROM accounts WHERE user_id=@u)");
        check.Parameters.AddWithValue("u", userId);
        var exists = (bool)(await check.ExecuteScalarAsync(ct))!;
        return exists ? Results.Conflict(new { error = "Balance overflow" }) : Results.NotFound(new { error = "Account not found" });
    }
    await using (var cmd = new NpgsqlCommand("INSERT INTO ledger(user_id,delta) VALUES (@u,@a)", conn, tx))
    {
        cmd.Parameters.AddWithValue("u", userId);
        cmd.Parameters.AddWithValue("a", req.Amount);
        await cmd.ExecuteNonQueryAsync(ct);
    }
    await tx.CommitAsync(ct);
    return Results.Ok(new { userId, balance });
});
app.MapGet("/api/accounts/{userId}", async (string userId, CancellationToken ct) =>
{
    await using var cmd = db.CreateCommand("SELECT balance FROM accounts WHERE user_id=@u");
    cmd.Parameters.AddWithValue("u", userId);
    var balance = await cmd.ExecuteScalarAsync(ct);
    return balance is null ? Results.NotFound() : Results.Ok(new { userId, balance });
});
app.Run();
record CreateAccount(string UserId);
record TopUp(long Amount);
record PaymentRequested(Guid OrderId, string UserId, long Amount);
record PaymentCompleted(Guid OrderId, string UserId, string Status, string? Reason);
sealed class PaymentRequestWorker(NpgsqlDataSource db, IConfiguration cfg, ILogger<PaymentRequestWorker> log) : BackgroundService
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
                        var msg = JsonSerializer.Deserialize<PaymentRequested>(ea.Body.Span)!;
                        if (msg.Amount <= 0 || string.IsNullOrWhiteSpace(msg.UserId)) throw new InvalidDataException("Invalid payment request");
                        await using var conn = await db.OpenConnectionAsync(ct);
                        await using var tx = (NpgsqlTransaction)await conn.BeginTransactionAsync(ct);
                        // Serialize concurrent deliveries of the same business order before checking the inbox.
                        // The transaction-scoped lock is released automatically on commit or rollback.
                        await using (var orderLock = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended(@id, 0))", conn, tx))
                        {
                            orderLock.Parameters.AddWithValue("id", msg.OrderId.ToString("D"));
                            await orderLock.ExecuteNonQueryAsync(ct);
                        }
                        // A unique order ID is the business idempotency key, independent of broker message ID.
                        await using var prior = new NpgsqlCommand("SELECT user_id,amount,status,reason FROM payment_inbox WHERE order_id=@id", conn, tx);
                        prior.Parameters.AddWithValue("id", msg.OrderId);
                        string status;
                        string? reason;
                        await using (var r = await prior.ExecuteReaderAsync(ct))
                        {
                            if (await r.ReadAsync(ct))
                            {
                                if (r.GetString(0) != msg.UserId || r.GetInt64(1) != msg.Amount) throw new InvalidDataException("Conflicting duplicate order ID");
                                status = r.GetString(2);
                                reason = r.IsDBNull(3) ? null : r.GetString(3);
                            }
                            else { status = "NEW"; reason = null; }
                        }
                        if (status == "NEW")
                        {
                            // Lock account row and serialize all payments for the same user.
                            await using var lockCmd = new NpgsqlCommand("SELECT balance FROM accounts WHERE user_id=@u FOR UPDATE", conn, tx);
                            lockCmd.Parameters.AddWithValue("u", msg.UserId);
                            var current = await lockCmd.ExecuteScalarAsync(ct);
                            if (current is null) { status = "FAILED"; reason = "ACCOUNT_NOT_FOUND"; }
                            else if ((long)current < msg.Amount) { status = "FAILED"; reason = "INSUFFICIENT_FUNDS"; }
                            else
                            {
                                await using var debit = new NpgsqlCommand("UPDATE accounts SET balance=balance-@a WHERE user_id=@u", conn, tx);
                                debit.Parameters.AddWithValue("u", msg.UserId);
                                debit.Parameters.AddWithValue("a", msg.Amount);
                                await debit.ExecuteNonQueryAsync(ct);
                                await using var ledger = new NpgsqlCommand("INSERT INTO ledger(user_id,order_id,delta) VALUES (@u,@id,@delta)", conn, tx);
                                ledger.Parameters.AddWithValue("u", msg.UserId);
                                ledger.Parameters.AddWithValue("id", msg.OrderId);
                                ledger.Parameters.AddWithValue("delta", -msg.Amount);
                                await ledger.ExecuteNonQueryAsync(ct);
                                status = "PAID";
                            }
                            await using var insert = new NpgsqlCommand("INSERT INTO payment_inbox(order_id,user_id,amount,status,reason) VALUES (@id,@u,@a,@s,@r)", conn, tx);
                            insert.Parameters.AddWithValue("id", msg.OrderId);
                            insert.Parameters.AddWithValue("u", msg.UserId);
                            insert.Parameters.AddWithValue("a", msg.Amount);
                            insert.Parameters.AddWithValue("s", status);
                            insert.Parameters.AddWithValue("r", (object?)reason ?? DBNull.Value);
                            await insert.ExecuteNonQueryAsync(ct);
                            await Infra.InsertOutbox(conn, tx, "payment.completed", new PaymentCompleted(msg.OrderId, msg.UserId, status, reason), ct);
                        }
                        await tx.CommitAsync(ct);
                        channel.BasicAck(ea.DeliveryTag, false);
                    }
                    catch (Exception ex) when (ex is JsonException or InvalidDataException)
                    {
                        log.LogWarning(ex, "Invalid payment request; dead-lettering");
                        channel.BasicNack(ea.DeliveryTag, false, false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
                    catch (Exception ex) { log.LogError(ex, "Payment handling failed; requeueing"); channel.BasicNack(ea.DeliveryTag, false, true); }
                };
                channel.BasicConsume("payments.requests", false, consumer);
                await Task.Delay(Timeout.Infinite, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
            catch (Exception ex) { log.LogError(ex, "Payment consumer reconnecting"); await Task.Delay(2000, ct); }
        }
    }
}
