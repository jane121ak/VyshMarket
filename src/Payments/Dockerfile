FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src
COPY src/Payments/Payments.csproj src/Payments/
RUN dotnet restore src/Payments/Payments.csproj
COPY src/Payments/ src/Payments/
COPY shared/Infrastructure.cs shared/Infrastructure.cs
RUN dotnet publish src/Payments/Payments.csproj -c Release -o /app/publish --no-restore
FROM mcr.microsoft.com/dotnet/aspnet:8.0
WORKDIR /app
COPY --from=build /app/publish .
ENV ASPNETCORE_URLS=http://+:8080
ENTRYPOINT ["dotnet", "Payments.dll"]
