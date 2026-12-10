# 4MOST target clean-up (`qmost_db_utils`)

`remove_4most_targets.py` takes targets out of use in the 4MOST transients API: after a test, or to correct a mistake. It replaces `query_tides_db.py` and `cleanup_by_date.py` (removed 2026-12: they had no subsurvey filter, defaulted to `active = True`, and had no confirmation step).

**Policy (agreed with 4MOST, 2026-12):**
- **Default: deactivate** (`is_active=false`). Once OSTD is switched on, this is the only clean-up. A production mistake is deactivated, never deleted. Examples: a true duplicate (all fields identical), or two targets at the same position that should have been linked.
- **`--delete`: only in the testing period, while OSTD is switched off.** 4MOST refuses DELETE anyway for a target OpSys have ingested; the tool then lists it as "cannot delete".

## Safety

- **One survey at a time, with its own key.** `--survey s10` uses `FOURMOST_*`; `--survey s16` uses `FOURMOST_S16_*`. Each 4FS_WI key only sees its own survey's targets.
- **Only that survey's own subsurveys can be selected:**
  - S10: `tides-sn`, `tides-host`;
  - S16: `T_TDE`, `T_TDEHOST`;
  - survey 15's other programme (`source`) never.
- **At least one selection criterion besides `--survey`.** Criteria are ANDed.
- **Every criterion is re-checked on what 4MOST returns**, including survey and subsurvey. A filter the API ignores can never widen the selection. A raw `--filter` can't be re-checked, so it needs another criterion with it.
- **Without `--yes` it only prints** the table: pk, name, subsurvey, active, ingested, local row, linked to, linked from, action.
- **With `--yes` you type the number of targets** (or pass `--confirm-count N` in a script).
- **Production writes still need `TIDES_ENV=production`.**
- **Everything is recorded:**
  - every PATCH/DELETE is logged in `tides_4most_log`, with the survey whose key made it;
  - deactivated: the local row (`tides_master` or `s16.targets`) gets `active=false`, and a `deactivated` event is written;
  - deleted: the local row is cleared (`active=false`, no `pk_4most`), and a `4most_deleted` event is written;
  - events go to `tides_events` / `s16.events`.
- **Links are reported.** If another survey's target was linked to a deleted one (its `linked_targ_id` is the deleted pk), the tool says so. Remove that one with the other survey's key (`--survey s16 --pk …`) if it was a test target too.

## Selection criteria

| option | meaning |
|---|---|
| `--pk 1 2 …` | 4FS_WI ids (our `pk_4most`) |
| `--name A B …`, `--name-startswith X`, `--name-contains X` | names |
| `--subsurvey X` | one of the survey's own subsurveys (default: all of them) |
| `--active true\|false` | 4MOST `is_active` |
| `--ingested true\|false` | whether OSTD has ingested it (`date_ingested`) |
| `--submitted-after T`, `--submitted-before T` | 4MOST `date_submitted` (ISO time, UTC if no zone). Finds targets our database never heard of (e.g. a POST whose response was lost) |
| `--cone RA DEC RADIUS_ARCSEC` | position |
| `--since-log T` | every target our flow created since T (from `tides_4most_log` and the `4most_created` events) |
| `--local-where "SQL"` | targets whose row in our table matches the condition |
| `--filter 'field__lookup=value'` | any other 4FS_WI filter (repeatable) |

## Examples (from the repo root, with the project `.env`)

```bash
# What did the S10 test this morning leave in 4MOST? (prints only)
python qmost_db_utils/remove_4most_targets.py --survey s10 --submitted-after 2026-12-04T09:00

# Production mistake: deactivate two targets (the default action)
python qmost_db_utils/remove_4most_targets.py --survey s10 --pk 123 124 --yes

# Testing period only (OSTD off): delete exactly the targets our flow created since then
python qmost_db_utils/remove_4most_targets.py --survey s10 --since-log 2026-12-04T09:00 --delete --yes

# Testing period only: S16 test targets by name
python qmost_db_utils/remove_4most_targets.py --survey s16 --name-startswith TEST- --delete --yes
```

Tested against the fake 4MOST in `testing/test_linked_targets.py` (section K).
