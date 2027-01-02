-- Retire the previous NumberingService MySQL coordination tables.
-- Run only after populated SQLite cutover, recovery, backup/restore, owner-generation
-- fencing, and cross-store consistency have been accepted.
-- This script drops only the three coordination tables. It does not touch nntpgroups
-- or any other catalogue table.
-- Do not execute this script against a live database until that acceptance.

DROP TABLE IF EXISTS numbering_allocator_state;
DROP TABLE IF EXISTS numbering_owner;
DROP TABLE IF EXISTS numbering_schema;
