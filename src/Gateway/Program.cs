var builder = WebApplication.CreateBuilder(args);

builder.Services.AddHttpClient("orders", client =>
{
    client.BaseAddress = new Uri(builder.Configuration["OrdersUrl"]!);
});

builder.Services.AddHttpClient("payments", client =>
{
    client.BaseAddress = new Uri(builder.Configuration["PaymentsUrl"]!);
});

var app = builder.Build();

app.MapGet("/health", () =>
    Results.Ok(new { status = "ok" })
);

app.MapMethods(
    "/api/{**path}",
    new[] { "GET", "POST" },
    async (
        HttpContext context,
        IHttpClientFactory factory,
        string path
    ) =>
    {
        var target = path.StartsWith(
            "accounts",
            StringComparison.OrdinalIgnoreCase
        )
            ? "payments"
            : path.StartsWith(
                "orders",
                StringComparison.OrdinalIgnoreCase
            )
                ? "orders"
                : null;

        if (target is null)
        {
            return Results.NotFound();
        }

        var requestPath = "/api/" + path + context.Request.QueryString;

        using var request = new HttpRequestMessage(
            new HttpMethod(context.Request.Method),
            requestPath
        );

        if (HttpMethods.IsPost(context.Request.Method))
        {
            request.Content = new StreamContent(context.Request.Body);

            request.Content.Headers.ContentType =
                new System.Net.Http.Headers.MediaTypeHeaderValue(
                    context.Request.ContentType ?? "application/json"
                );
        }

        try
        {
            using var response = await factory
                .CreateClient(target)
                .SendAsync(
                    request,
                    HttpCompletionOption.ResponseHeadersRead,
                    context.RequestAborted
                );

            context.Response.StatusCode = (int)response.StatusCode;

            if (response.Content.Headers.ContentType is not null)
            {
                context.Response.ContentType =
                    response.Content.Headers.ContentType.ToString();
            }

            await response.Content.CopyToAsync(
                context.Response.Body,
                context.RequestAborted
            );

            return Results.Empty;
        }
        catch (HttpRequestException)
        {
            return Results.Json(
                new { error = "Service unavailable" },
                statusCode: 503
            );
        }
    }
);

app.Run();
