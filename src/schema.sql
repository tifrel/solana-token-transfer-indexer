-- Registry and replay-safe transfer storage; applied once during startup initialization.
CREATE TABLE IF NOT EXISTS mints (
    address TEXT PRIMARY KEY NOT NULL,
    name TEXT NOT NULL,
    decimals INTEGER NOT NULL CHECK (decimals BETWEEN 0 AND 255),
    standard TEXT NOT NULL CHECK (standard IN ('spl', 'token-2022')),
    first_indexed_slot INTEGER CHECK (first_indexed_slot >= 0),
    -- SQLite STRICT stores UTC CURRENT_TIMESTAMP values as text.
    first_indexed_at TEXT,
    last_indexed_slot INTEGER CHECK (last_indexed_slot >= 0),
    last_indexed_at TEXT
) STRICT, WITHOUT ROWID;

-- One row per executed transfer instruction, including transfers invoked through CPI.
CREATE TABLE IF NOT EXISTS transfers (
    slot_id INTEGER NOT NULL CHECK (slot_id >= 0),
    signature TEXT NOT NULL,
    transaction_index INTEGER NOT NULL CHECK (transaction_index >= 0),
    instruction_index INTEGER NOT NULL CHECK (instruction_index BETWEEN 0 AND 4294967295),
    -- -1 distinguishes an outer transfer from CPI positions without nullable key fields.
    inner_instruction_index INTEGER NOT NULL CHECK (inner_instruction_index BETWEEN -1 AND 4294967295),
    mint TEXT NOT NULL REFERENCES mints(address),
    transfer_type TEXT NOT NULL CHECK (transfer_type IN ('transfer', 'transfer_checked', 'transfer_checked_with_fee')),
    source TEXT NOT NULL,
    destination TEXT NOT NULL,
    source_owner TEXT,
    destination_owner TEXT,
    -- Raw u64 amounts can exceed SQLite's signed INTEGER range; never store UI floats.
    amount TEXT NOT NULL CHECK (length(amount) > 0 AND amount NOT GLOB '*[^0-9]*'),
    fee TEXT CHECK (length(fee) > 0 AND fee NOT GLOB '*[^0-9]*'), -- Token-2022
    PRIMARY KEY (slot_id, signature, instruction_index, inner_instruction_index)
) STRICT, WITHOUT ROWID;


-- Devnet mints; conflicts preserve metadata and indexing progress.
INSERT INTO mints (address, name, decimals, standard, last_indexed_slot) VALUES
    ('4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU', 'USDC', 6, 'spl', 528120451)
    -- ('So11111111111111111111111111111111111111112', 'WSOL', 9, 'spl', 527968948),
    -- ('9pan9bMn5HatX4EJdBwg9VgCa7Uz5HL8N1m5D3NdXejP', 'WSOL', 9, 'token-2022', 527968948)
ON CONFLICT(address) DO NOTHING;
