# cTrader price server

Streams live prices from the cTrader Open API.

## Deploy on Northflank
1. Create a combined service from this repository, build type: Dockerfile.
2. Add the variables listed in `.env.example` as runtime variables.
3. Expose port 8080 as public HTTP. Run one instance only.
4. If available, add a volume at `/data` to keep refreshed tokens.

## Endpoints
- `/health`
- `/prices`
- `/prices/EURUSD`
