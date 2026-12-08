/**
 * A small subset of an X12 835 (electronic remittance advice): enough to reconcile
 * payments against claims. Segments end with `~`, elements are separated by `*`.
 *   BPR02  total payment amount
 *   TRN02  check / EFT trace number (identifies the remittance)
 *   N1*PR  payer name
 *   CLP    one claim: CLP01 claim id, CLP02 status code (4 = denied),
 *          CLP03 billed amount, CLP04 paid amount
 * Real 835 files carry much more (service lines, adjustments, envelopes); this parser
 * skips every other segment.
 */
export interface RemittanceClaim {
  line: number;
  claimId: string;
  statusCode: string;
  billedCents: number;
  paidCents: number;
}

export interface RemittanceFile {
  traceNumber: string;
  payer: string;
  totalPaidCents: number;
  claims: RemittanceClaim[];
}

export class RemittanceParseError extends Error {}

const AMOUNT = /^-?\d+(\.\d{1,2})?$/;

function cents(value: string | undefined, where: string): number {
  if (!value || !AMOUNT.test(value)) throw new RemittanceParseError(`${where}: "${value ?? ''}" is not an amount`);
  return Math.round(Number(value) * 100);
}

export function parseRemittance(text: string): RemittanceFile {
  const segments = text
    .split('~')
    .map((s) => s.trim())
    .filter(Boolean)
    .map((s) => s.split('*'));
  let traceNumber: string | undefined;
  let totalPaidCents: number | undefined;
  let payer = '';
  const claims: RemittanceClaim[] = [];

  segments.forEach((seg, i) => {
    switch (seg[0]) {
      case 'BPR':
        totalPaidCents = cents(seg[2], `segment ${i + 1} BPR02`);
        break;
      case 'TRN':
        traceNumber = seg[2];
        break;
      case 'N1':
        if (seg[1] === 'PR') payer = seg[2] ?? '';
        break;
      case 'CLP':
        if (!seg[1] || !seg[2]) throw new RemittanceParseError(`segment ${i + 1}: CLP needs a claim id and status code`);
        claims.push({
          line: claims.length + 1,
          claimId: seg[1],
          statusCode: seg[2],
          billedCents: cents(seg[3], `segment ${i + 1} CLP03`),
          paidCents: cents(seg[4], `segment ${i + 1} CLP04`),
        });
        break;
    }
  });

  if (!traceNumber) throw new RemittanceParseError('missing TRN segment (trace number)');
  if (totalPaidCents === undefined) throw new RemittanceParseError('missing BPR segment (total payment)');
  if (!claims.length) throw new RemittanceParseError('no CLP segments (claims)');
  return { traceNumber, payer, totalPaidCents, claims };
}
