# cTrader price server

Streams live prices and candles from the cTrader Open API, only for the pairs in your dashboard.
Set `DASHBOARD_URL` and `EA_API_KEY` (the EA's key). The pair list is re-read every 60 seconds.

## Deploy on Northflank
1. Create a combined service from this repository, build type: Dockerfile.
2. Add the variables listed in `.env.example` as runtime variables.
3. Expose port 8080 as public HTTP. Run one instance only.
4. If available, add a volume at `/data` to keep refreshed tokens.

## Endpoints
- `/health`
- `/prices`
- `/prices/EURUSD`
- `/candles?symbol=EURUSD&tf=H1` (M5, M15, M30, H1, H4, D1)
