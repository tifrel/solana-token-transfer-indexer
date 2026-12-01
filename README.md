# Solana token transfer indexer

A Rust PoC that indexes finalized SPL Token and Token-2022 transfers into SQLite. Each mint has an independent worker that catches up through historical RPC (`getBlocks`/`getBlock`), then switches to LaserStream. Persisted slot checkpoints and transfer upserts make restarts replay-safe; new mints can backfill without interrupting existing streams:

![Architecture diagram][image2]

## Configuration

Requires Rust/Cargo and Helius RPC and LaserStream access. Create `.env` with the following settings; exported environment variables take precedence. Both endpoints must use the same cluster (devnet for this demo).

```dotenv
HELIUS_API_KEY=<your-api-key>
HELIUS_RPC_ENDPOINT=<devnet-rpc-url>
LASERSTREAM_ENDPOINT=<devnet-laserstream-url>
DATABASE_PATH=demo.sqlite
HELIUS_MAX_RPS=10
BACKFILL_THRESHOLD=150
BACKFILL_INTERVAL_DEFAULT=300
```

- `HELIUS_MAX_RPS`: positive HTTP requests/second budget shared across all workers; defaults to **10**. Match your Helius plan.
- `BACKFILL_THRESHOLD`: gaps larger than this many slots use historical RPC; smaller gaps use LaserStream replay.
- `BACKFILL_INTERVAL_DEFAULT`: lookback in slots when a mint has no saved starting slot. All settings except RPS are required.

## Short devnet demo

Requires the Solana CLI and `sqlite3`. Run from the repository root with a fresh `demo.sqlite`, using the config above.

1. Precompile the service:

   ```sh
   cargo build --release
   ```

2. Get the current slot and bootstrap the database with devnet USDC:

   ```sh
   slot=$(solana slot --url devnet)
   sqlite3 -cmd ".read src/schema.sql" demo.sqlite "
     INSERT INTO mints (address, name, decimals, standard, first_indexed_slot, last_indexed_slot) VALUES
       ('4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU', 'USDC', 6, 'spl', $slot, $slot)
     ON CONFLICT(address) DO UPDATE SET last_indexed_slot = excluded.last_indexed_slot;"
   ```

3. In a second shell, display the latest transfers every 200 ms (amounts are raw token units):

   ```sh
   while true; do
    printf '\033[H'
    sqlite3 -header -column demo.sqlite "
      SELECT t.slot_id, m.name AS mint, t.amount
      FROM transfers t JOIN mints m ON m.address = t.mint
      ORDER BY t.slot_id DESC, t.transaction_index DESC
      LIMIT 12;" | sed $'s/$/\033[K/'
    printf '\033[J'
    sleep 0.2
   done
   ```

4. In a third shell, start the service and watch finalized transfers populate the table:

   ```sh
   cargo run --release
   ```

5. In the original shell, add devnet wrapped SOL:

   ```sh
   sqlite3 demo.sqlite "INSERT INTO mints (address, name, decimals, standard, first_indexed_slot, last_indexed_slot)
     VALUES ('So11111111111111111111111111111111111111112', 'WSOL', 9, 'spl', $slot, $slot);"
   ```

   The service polls the registry every five seconds. WSOL starts at the specified slot (or at the default if omitted), backfills if the threshold is surpassed, then streams alongside USDC. As matching finalized transfers are found, rows appear in the SQL-watching shell.

Alternatively, one can could omit the slot when inserting a new mint to use the default fallback, or try a Token-2022 standard mint, such as `9pan9bMn5HatX4EJdBwg9VgCa7Uz5HL8N1m5D3NdXejP`for the WSOL variant.

[image2]: https://x02.me/i/C0WcSn.png
