"""Clear a drawdown-guard halt - the only way to let the bot open positions again after it.

    python -m src.risk.resume --db trading_bot_testnet --reason "reviewed: regime change, strategy OK"

The reason is stored in the risk_events table. The running bot picks the change up at its next
check (within 5 minutes); no restart is needed. Use --status to only show the guard state.
"""
import argparse
import os
import sys


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", required=True, help="database of the bot to resume, e.g. trading_bot_testnet or trading_bot")
    ap.add_argument("--reason", help="why trading is resumed (required unless --status)")
    ap.add_argument("--status", action="store_true", help="only print the guard state and its recent events")
    args = ap.parse_args()
    os.environ["BOT_DB_NAME"] = args.db
    from src.database.db_handler import execute_query  # after BOT_DB_NAME is set
    from src.risk.drawdown_guard import resume

    rows = execute_query("SELECT tier, halted, drawdown, peak_equity, bot_equity, halted_at, updated_at "
                         "FROM risk_guard WHERE id = 1", fetch=True)
    if rows:
        tier, halted, dd, peak, eq, halted_at, upd = rows[0]
        print(f"[{args.db}] tier={tier} halted={halted} drawdown={float(dd or 0):.1%} peak={float(peak):.2f} "
              f"equity={float(eq or 0):.2f} halted_at={halted_at} updated={upd}")
    else:
        print(f"[{args.db}] no guard state yet")
    if args.status:
        for t, ev, detail in execute_query("SELECT time, event, detail FROM risk_events ORDER BY id DESC LIMIT 10", fetch=True):
            print(f"  {t:%Y-%m-%d %H:%M} {ev}: {detail}")
        return 0
    if not args.reason or len(args.reason.strip()) < 5:
        print("--reason is required (at least a few words): it is recorded with the resume")
        return 2
    print(resume(execute_query, args.reason.strip()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
