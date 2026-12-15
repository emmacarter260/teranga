# Setlistlive

Setlistlive is a small setlist sync board for bands and small venues.
One process serves the board pages, the live feed, and a status endpoint.

## Run

```sh
npm install
SESSION_KEY=change-me npm start
```

The server listens on `PORT` (default 8080). Health is at `/api/status`.
