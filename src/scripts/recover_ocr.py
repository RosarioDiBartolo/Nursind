"""Generate resumable, non-mutating OCR recovery proposals from completed Extract receipts."""
import argparse
from _bootstrap import bootstrap
bootstrap()

from core.documents.ocr_recovery import plan_lot, recover_lot
from core.documents.ocr_recovery_policy import RECOVERY_REASONS
from core.drive.logging_utils import setup_logging
from core.semantic.cli import add_scope, add_json_option, run_lots


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    add_scope(parser)
    parser.add_argument('--plan-only', action='store_true', help='Conta candidati senza OCR, senza scrivere file')
    parser.add_argument('--limit', type=int, help='Numero massimo di nuove pagine per lotto')
    parser.add_argument('--reason', choices=RECOVERY_REASONS, help='Filtra per motivo')
    parser.add_argument('--max-cells', type=int, default=32, help='Numero massimo di token per pagina; aumentare per completare i rinviati senza ripetere i token gia letti')
    parser.add_argument('--verbose', '-v', action='store_true')
    add_json_option(parser)
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    if (args.limit is not None and args.limit < 1) or args.max_cells < 1:
        parser.error('I limiti devono essere positivi')
    reports = []

    def execute(root):
        result = plan_lot(root, reason=args.reason) if args.plan_only else recover_lot(root, limit=args.limit, max_cells=args.max_cells, reason=args.reason)
        reports.append(result)
        return {**result,
                'outcomes': [{'step': 'ocr_recovery', 'status': result['status']}]}

    code = run_lots(args, execute, description='OCR Recovery shadow')
    if not args.json and reports:
        from collections import Counter
        totals = Counter()
        for result in reports:
            totals.update(result['stats'])
        if args.plan_only:
            print(f"OCR plan | pagine OCR={totals['ocr_pages']} | pagine candidate={totals['candidate_pages']} | token candidati={totals['candidate_tokens']} | documenti non verificabili={totals['failed_documents']}")
            return code
        print(f"OCR shadow | nuove={totals['new_pages']} riusate={totals['reused_pages']} "
              f"proposte={totals['suggested_invalid_repair'] + totals['suggested_ambiguous_repair']} "
              f"testo_da_revisionare={totals['review_changed_text']} conflitti={totals['review_changed_valid']} "
              f"token_nuovi={totals['new_cells']} token_riusati={totals['reused_cells']} "
              f"fallite={totals['failed_pages']} rinviate={totals['deferred_pages']} | "
              f"report: <lotto>/artifacts/ocr_recovery/report.json")
    return code


if __name__ == '__main__':
    raise SystemExit(main())
