import type { Effects } from '../core/effects';
import type { Metrics } from '../core/metrics';
import type { KeyedMutex } from '../core/mutex';
import type { EventHandler, Pipeline } from '../core/pipeline';
import type { Clock, StoredEvent } from '../core/types';
import { parseRemittance, type RemittanceClaim } from './remittance-parser';

export interface Claim {
  tenantId: string;
  claimId: string;
  expectedCents: number;
  status: 'open' | 'paid';
  /** `${traceNumber}:${line}` of the remittance line that paid it. */
  paidBy?: string;
}

export type ExceptionReason = 'unknown_claim' | 'denied' | 'amount_mismatch' | 'already_paid' | 'file_total_mismatch';

export interface RemitException {
  id: string;
  tenantId: string;
  traceNumber: string;
  claimId?: string;
  reason: ExceptionReason;
  detail: string;
  createdAt: number;
}

export interface Posting {
  tenantId: string;
  traceNumber: string;
  line: number;
  claimId: string;
  amountCents: number;
  postedAt: number;
}

interface PaymentPayload extends RemittanceClaim {
  traceNumber: string;
  payer: string;
}

export interface RemittanceSummary {
  traceNumber: string;
  payer: string;
  lines: number;
  totalPaidCents: number;
  posted: { count: number; cents: number };
  exceptions: { count: number; byReason: Partial<Record<ExceptionReason, number>> };
  pending: number;
}

export interface RemittanceDeps {
  effects: Effects;
  mutex: KeyedMutex;
  metrics: Metrics;
  now: Clock;
  claims: Omit<Claim, 'status' | 'paidBy'>[];
}

const money = (c: number) => (c / 100).toFixed(2);

/**
 * Scenario for medical billing A/R: a payer's remittance file is split into one event per
 * claim line. Each line either posts against the matching open claim or lands in the
 * exceptions list with a reason a biller can act on. Re-submitting a file is safe: every
 * line has a stable event id, so nothing is posted twice and no exception is repeated.
 */
export class RemittanceProcessor implements EventHandler {
  readonly type = 'remit.payment';
  private readonly claims = new Map<string, Claim>();
  private readonly files = new Map<string, { tenantId: string; payer: string; lines: number; totalPaidCents: number }>();
  private readonly postings: Posting[] = [];
  private readonly exceptions = new Map<string, RemitException>();

  constructor(private readonly d: RemittanceDeps) {
    for (const c of d.claims) this.claims.set(`${c.tenantId}:${c.claimId}`, { ...c, status: 'open' });
  }

  validate(p: Record<string, unknown>): string | undefined {
    if (typeof p.traceNumber !== 'string' || typeof p.claimId !== 'string') return 'payload needs traceNumber and claimId';
    if (!Number.isInteger(p.line) || !Number.isInteger(p.paidCents) || !Number.isInteger(p.billedCents)) return 'payload needs integer line, paidCents, billedCents';
    if (typeof p.statusCode !== 'string') return 'payload.statusCode must be a string';
    return undefined;
  }

  /** Parses a file and ingests one event per claim line. Throws RemittanceParseError on a bad file. */
  async submit(tenantId: string, content: string, pipeline: Pipeline) {
    const file = parseRemittance(content);
    const trace = file.traceNumber;
    if (!this.files.has(trace)) this.files.set(trace, { tenantId, payer: file.payer, lines: file.claims.length, totalPaidCents: file.totalPaidCents });

    const sum = file.claims.reduce((s, c) => s + c.paidCents, 0);
    if (sum !== file.totalPaidCents) {
      this.addException(`${trace}:file`, { tenantId, traceNumber: trace, reason: 'file_total_mismatch', detail: `BPR total ${money(file.totalPaidCents)} but claim lines add up to ${money(sum)}` });
    }

    const occurredAt = new Date(this.d.now()).toISOString();
    const results = await pipeline.ingestMany(
      file.claims.map((c) => ({
        tenantId,
        eventId: `remit:${trace}:${c.line}`,
        type: this.type,
        source: `era:${trace}`,
        occurredAt,
        payload: { ...c, traceNumber: trace, payer: file.payer },
      })),
    );
    return {
      traceNumber: trace,
      lines: file.claims.length,
      accepted: results.filter((r) => r.status === 'accepted').length,
      duplicates: results.filter((r) => r.status === 'duplicate').length,
      rejected: results.filter((r) => r.status === 'rejected'),
    };
  }

  async handle(e: StoredEvent): Promise<void> {
    const p = e.payload as unknown as PaymentPayload;
    const lineKey = `${p.traceNumber}:${p.line}`;
    const base = { tenantId: e.tenantId, traceNumber: p.traceNumber, claimId: p.claimId };
    await this.d.mutex.run(`claim:${e.tenantId}:${p.claimId}`, async () => {
      const claim = this.claims.get(`${e.tenantId}:${p.claimId}`);
      if (!claim) return this.addException(lineKey, { ...base, reason: 'unknown_claim', detail: `No claim ${p.claimId} on file; paid ${money(p.paidCents)}` });
      if (p.statusCode === '4') return this.addException(lineKey, { ...base, reason: 'denied', detail: `Payer denied claim ${p.claimId} (CLP02 = 4)` });
      if (claim.status === 'paid') {
        if (claim.paidBy === lineKey) return; // this line already posted (a retry)
        return this.addException(lineKey, { ...base, reason: 'already_paid', detail: `Claim ${p.claimId} was already paid by ${claim.paidBy}` });
      }
      if (p.paidCents !== claim.expectedCents) {
        return this.addException(lineKey, { ...base, reason: 'amount_mismatch', detail: `Expected ${money(claim.expectedCents)}, paid ${money(p.paidCents)}` });
      }
      await this.d.effects.once(`post:${e.tenantId}:${lineKey}`, async () => {
        this.postings.push({ tenantId: e.tenantId, traceNumber: p.traceNumber, line: p.line, claimId: p.claimId, amountCents: p.paidCents, postedAt: this.d.now() });
        claim.status = 'paid';
        claim.paidBy = lineKey;
        this.d.metrics.inc('remit_posted');
      });
    });
  }

  summary(traceNumber: string): RemittanceSummary | undefined {
    const f = this.files.get(traceNumber);
    if (!f) return undefined;
    const posted = this.postings.filter((p) => p.traceNumber === traceNumber);
    const exceptions = [...this.exceptions.values()].filter((x) => x.traceNumber === traceNumber);
    const byReason: Partial<Record<ExceptionReason, number>> = {};
    for (const x of exceptions) byReason[x.reason] = (byReason[x.reason] ?? 0) + 1;
    const lineExceptions = exceptions.filter((x) => x.reason !== 'file_total_mismatch').length;
    return {
      traceNumber,
      payer: f.payer,
      lines: f.lines,
      totalPaidCents: f.totalPaidCents,
      posted: { count: posted.length, cents: posted.reduce((s, p) => s + p.amountCents, 0) },
      exceptions: { count: exceptions.length, byReason },
      pending: f.lines - posted.length - lineExceptions,
    };
  }

  listExceptions(): RemitException[] {
    return [...this.exceptions.values()];
  }

  listPostings(): Posting[] {
    return [...this.postings];
  }

  claim(tenantId: string, claimId: string): Claim | undefined {
    return this.claims.get(`${tenantId}:${claimId}`);
  }

  /** Keyed, so a retried or re-submitted line never creates a second exception. */
  private addException(id: string, x: Omit<RemitException, 'id' | 'createdAt'>): void {
    if (this.exceptions.has(id)) return;
    this.exceptions.set(id, { ...x, id, createdAt: this.d.now() });
    this.d.metrics.inc(`remit_exception:${x.reason}`);
  }
}
