import { BadRequestException, Body, Controller, ForbiddenException, Get, HttpCode, Inject, NotFoundException, Param, Post } from '@nestjs/common';
import { config } from './config';
import { RemittanceParseError } from './scenarios/remittance-parser';
import { SERVICES, type Services } from './services';

const MAX_BATCH = 1000;

@Controller()
export class ApiController {
  constructor(@Inject(SERVICES) private readonly s: Services) {}

  @Get('health')
  async health() {
    return { status: 'ok', eventTypes: this.s.pipeline.types(), store: await this.s.store.counts(), queue: await this.s.queue.stats() };
  }

  /** One event, or `{ "events": [...] }`. Each event gets its own result; a resend is reported as a duplicate, not an error. */
  @Post('events')
  @HttpCode(202)
  async events(@Body() body: unknown) {
    const batch = typeof body === 'object' && body !== null && Array.isArray((body as { events?: unknown }).events);
    const list: unknown[] = batch ? (body as { events: unknown[] }).events : [body];
    if (list.length > MAX_BATCH) throw new BadRequestException(`at most ${MAX_BATCH} events per request`);
    const results = await this.s.pipeline.ingestMany(list);
    if (!batch && results[0].status === 'rejected') throw new BadRequestException(results[0]);
    return { results };
  }

  @Get('incidents')
  incidents() {
    return this.s.crash.list();
  }

  @Post('incidents/:id/ack')
  ack(@Param('id') id: string) {
    const i = this.s.crash.acknowledge(id);
    if (!i) throw new NotFoundException(`no incident ${id}`);
    return i;
  }

  @Get('work-orders/:tenantId/:id')
  workOrder(@Param('tenantId') tenantId: string, @Param('id') id: string) {
    const v = this.s.workOrders.view(tenantId, id);
    if (!v) throw new NotFoundException(`no work order ${id}`);
    return v;
  }

  @Post('remittances')
  @HttpCode(202)
  async remittance(@Body() body: { tenantId?: unknown; content?: unknown }) {
    if (typeof body?.tenantId !== 'string' || typeof body?.content !== 'string') throw new BadRequestException('body needs tenantId and content (the 835 text)');
    try {
      return await this.s.remittance.submit(body.tenantId, body.content, this.s.pipeline);
    } catch (err) {
      if (err instanceof RemittanceParseError) throw new BadRequestException(err.message);
      throw err;
    }
  }

  @Get('remittances/:trace')
  remittanceSummary(@Param('trace') trace: string) {
    const s = this.s.remittance.summary(trace);
    if (!s) throw new NotFoundException(`no remittance ${trace}`);
    return s;
  }

  @Get('exceptions')
  exceptions() {
    return this.s.remittance.listExceptions();
  }

  @Get('dlq')
  deadLetters() {
    return this.s.queue.deadLetters();
  }

  @Post('dlq/:id/replay')
  async replay(@Param('id') id: string) {
    if (!(await this.s.queue.replay(id))) throw new NotFoundException(`no dead-lettered job ${id}`);
    return { replayed: id };
  }

  @Get('metrics')
  async metrics() {
    return {
      ...this.s.metrics.snapshot(),
      queue: await this.s.queue.stats(),
      store: await this.s.store.counts(),
      providers: {
        notificationsDelivered: this.s.notifier.delivered.length,
        notificationDuplicates: this.s.notifier.duplicateDeliveries,
        erpCalls: this.s.erp.calls,
        erpApplied: this.s.erp.appliedCount,
        erpDuplicateApplies: this.s.erp.duplicateApplies,
      },
    };
  }

  /** Demo-only fault injection. Disabled when NODE_ENV=production or FAULT_INJECTION=off. */
  @Post('faults')
  faults(@Body() body: { erpDown?: boolean; erpFailRate?: number; notifierFailRate?: number }) {
    if (!config.faultInjection) throw new ForbiddenException('fault injection is disabled');
    if (typeof body?.erpDown === 'boolean') this.s.erp.down = body.erpDown;
    if (typeof body?.erpFailRate === 'number') this.s.erp.failRate = body.erpFailRate;
    if (typeof body?.notifierFailRate === 'number') this.s.notifier.failRate = body.notifierFailRate;
    return { erpDown: this.s.erp.down, erpFailRate: this.s.erp.failRate, notifierFailRate: this.s.notifier.failRate };
  }
}
