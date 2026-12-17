// Overview page with the tenant profile, month-to-date usage and per-model
// breakdown.
//
// Author: Animesh Kumar Dubey

import { ChangeDetectionStrategy, Component, computed, inject } from '@angular/core';
import { MatButtonModule } from '@angular/material/button';
import { MatProgressBarModule } from '@angular/material/progress-bar';
import { RouterLink } from '@angular/router';
import { toApiProblem } from '../../core/api-error';
import { GatewayApi } from '../../core/gateway-api.service';
import { formatInt, formatPercent, formatUsd, isStandIn } from '../../shared/format';
import { Icon } from '../../shared/icon';
import { PageHeader } from '../../shared/page-header';
import { Problem } from '../../shared/problem';
import { StatCard } from '../../shared/stat-card';

/** The tenant's month at a glance: budget, requests, cache hit rate, spend, and spend by model and provider. */
@Component({
  selector: 'app-overview-page',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [MatButtonModule, MatProgressBarModule, RouterLink, Icon, PageHeader, Problem, StatCard],
  templateUrl: './overview.html',
  styleUrl: './overview.scss',
})
export class OverviewPage {
  private readonly api = inject(GatewayApi);

  protected readonly tenant = this.api.tenantResource();
  protected readonly usage = this.api.usageResource();
  protected readonly breakdown = this.api.breakdownResource();

  protected readonly fmt = { formatInt, formatUsd, formatPercent, isStandIn };

  protected readonly problem = computed(() => {
    const error = this.tenant.error() ?? this.usage.error() ?? this.breakdown.error();
    return error ? toApiProblem(error) : null;
  });

  protected readonly subtitle = computed(() => {
    const t = this.tenant.value();
    const period = this.usage.value()?.period;
    return t
      ? `Tenant ${t.tenantId}, month to date${period ? ' (' + period + ', UTC)' : ''}.`
      : 'Month to date usage of the tenant this API key belongs to.';
  });

  protected readonly loading = computed(
    () => this.tenant.isLoading() || this.usage.isLoading() || this.breakdown.isLoading(),
  );

  /** Share of the monthly budget used, 0 to 100. */
  protected readonly budgetUsedPercent = computed(() => {
    const u = this.usage.value();
    if (!u || !u.monthlyTokenBudget) {
      return 0;
    }
    return Math.min(100, ((u.monthlyTokenBudget - u.remainingTokens) / u.monthlyTokenBudget) * 100);
  });

  protected readonly cacheHitRate = computed(() => {
    const u = this.usage.value();
    return u ? (formatPercent(u.cacheHits, u.requests) ?? 'no requests yet') : '–';
  });

  protected readonly rows = computed(() => this.breakdown.value()?.rows ?? []);

  /** Each row's share of the month's cost, or of requests when everything cost nothing (echo stand-in). */
  protected readonly shares = computed(() => {
    const rows = this.rows();
    const totalCost = rows.reduce((sum, r) => sum + r.costUsd, 0);
    const totalRequests = rows.reduce((sum, r) => sum + r.requests, 0);
    return rows.map((r) =>
      totalCost > 0
        ? (r.costUsd / totalCost) * 100
        : totalRequests
          ? (r.requests / totalRequests) * 100
          : 0,
    );
  });

  protected readonly sharesByCost = computed(() => this.rows().some((r) => r.costUsd > 0));

  protected reload(): void {
    this.tenant.reload();
    this.usage.reload();
    this.breakdown.reload();
  }
}
