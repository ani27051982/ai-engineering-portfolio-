// Usage and billing page listing recent ledger records with totals and CSV
// export.
//
// Author: Animesh Kumar Dubey

import { ChangeDetectionStrategy, Component, computed, inject, signal } from '@angular/core';
import { MatButtonModule } from '@angular/material/button';
import { MatButtonToggleModule } from '@angular/material/button-toggle';
import { MatProgressBarModule } from '@angular/material/progress-bar';
import { toApiProblem } from '../../core/api-error';
import { GatewayApi } from '../../core/gateway-api.service';
import { formatInt, formatTime, formatUsd, isStandIn } from '../../shared/format';
import { Icon } from '../../shared/icon';
import { PageHeader } from '../../shared/page-header';
import { Problem } from '../../shared/problem';
import { toCsv } from './usage-csv';

/** The tenant's usage ledger: one row per billable request with tokens and cost, newest first. */
@Component({
  selector: 'app-usage-page',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    MatButtonModule,
    MatButtonToggleModule,
    MatProgressBarModule,
    Icon,
    PageHeader,
    Problem,
  ],
  templateUrl: './usage.html',
  styleUrl: './usage.scss',
})
export class UsagePage {
  private readonly api = inject(GatewayApi);

  protected readonly limits = [50, 200, 1000];
  protected readonly limit = signal(50);
  protected readonly records = this.api.recordsResource(this.limit);

  protected readonly problem = computed(() => {
    const error = this.records.error();
    return error ? toApiProblem(error) : null;
  });

  protected readonly rows = computed(() => this.records.value() ?? []);
  protected readonly totals = computed(() =>
    this.rows().reduce(
      (t, r) => ({
        requests: t.requests + 1,
        cacheHits: t.cacheHits + (r.cacheHit ? 1 : 0),
        tokens: t.tokens + r.totalTokens,
        cost: t.cost + r.costUsd,
      }),
      { requests: 0, cacheHits: 0, tokens: 0, cost: 0 },
    ),
  );

  protected readonly fmt = { formatInt, formatTime, formatUsd, isStandIn };

  protected download(): void {
    const blob = new Blob([toCsv(this.rows())], { type: 'text/csv' });
    if (typeof URL.createObjectURL !== 'function') {
      return;
    }
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = 'usage-records.csv';
    a.click();
    URL.revokeObjectURL(url);
  }
}
