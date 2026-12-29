// Angular page that polls stats and decision events every two seconds and shows
// each decision with its reasons.
//
// Author: Animesh Kumar Dubey

import {
  ChangeDetectionStrategy,
  Component,
  DestroyRef,
  computed,
  inject,
  signal,
} from '@angular/core';
import { MatButtonModule } from '@angular/material/button';
import { MatButtonToggleModule } from '@angular/material/button-toggle';
import { MatCheckboxModule } from '@angular/material/checkbox';
import { RouterLink } from '@angular/router';
import { Subscription, forkJoin } from 'rxjs';
import { ApiProblem, toApiProblem } from '../../core/api-error';
import { Decision, DecisionEvent, Stats } from '../../core/api.models';
import { FraudApi } from '../../core/fraud-api.service';
import { Session } from '../../core/session';
import { ruleHits } from '../../core/reasons';
import { DecisionPill } from '../../shared/decision-pill';
import { formatInt, formatMoney, formatMs, formatPercent, formatTime } from '../../shared/format';
import { Icon } from '../../shared/icon';
import { PageHeader } from '../../shared/page-header';
import { Problem } from '../../shared/problem';
import { ReasonList } from '../../shared/reason-list';
import { ScoreBar } from '../../shared/score-bar';
import { StatCard } from '../../shared/stat-card';

/** How often the page polls the service while live. */
export const POLL_INTERVAL_MS = 2000;
/** How many of the newest events are fetched per poll. */
export const EVENT_WINDOW = 100;

type DecisionFilter = 'ALL' | Decision;

/**
 * The decision stream as it happens: polls GET /v1/stats and GET /v1/admin/events every two seconds and shows each
 * decision with its score against the live thresholds, its reasons and rule hits, and analyst resolutions.
 */
@Component({
  selector: 'app-live-page',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    MatButtonModule,
    MatButtonToggleModule,
    MatCheckboxModule,
    RouterLink,
    DecisionPill,
    Icon,
    PageHeader,
    Problem,
    ReasonList,
    ScoreBar,
    StatCard,
  ],
  templateUrl: './live.html',
  styleUrl: './live.scss',
})
export class LivePage {
  private readonly api = inject(FraudApi);
  protected readonly session = inject(Session);

  protected readonly stats = signal<Stats | null>(null);
  /** Newest first. */
  protected readonly events = signal<DecisionEvent[]>([]);
  protected readonly problem = signal<ApiProblem | null>(null);
  protected readonly loaded = signal(false);
  protected readonly lastUpdated = signal<Date | null>(null);
  protected readonly paused = signal(false);
  /** Highest sequence seen before the latest poll; newer rows are highlighted. */
  protected readonly seenUpTo = signal(0);

  protected readonly decisionFilter = signal<DecisionFilter>('ALL');
  protected readonly fallbackOnly = signal(false);
  protected readonly filters: DecisionFilter[] = ['ALL', 'APPROVE', 'REVIEW', 'DECLINE'];

  protected readonly visible = computed(() => {
    const decision = this.decisionFilter();
    const fallbackOnly = this.fallbackOnly();
    return this.events().filter(
      (e) =>
        (decision === 'ALL' || (e.type === 'DECISION' && e.decision === decision)) &&
        (!fallbackOnly || e.fallbackUsed),
    );
  });

  protected readonly fmt = {
    formatInt,
    formatMoney,
    formatMs,
    formatPercent,
    formatTime,
    ruleHits,
  };

  private timer?: ReturnType<typeof setTimeout>;
  private inFlight?: Subscription;

  constructor() {
    inject(DestroyRef).onDestroy(() => {
      clearTimeout(this.timer);
      this.inFlight?.unsubscribe();
    });
    this.poll();
  }

  protected togglePause(): void {
    this.paused.update((p) => !p);
    clearTimeout(this.timer);
    if (!this.paused()) {
      this.poll();
    }
  }

  protected refreshNow(): void {
    clearTimeout(this.timer);
    this.poll();
  }

  protected share(decision: Decision): string | null {
    const s = this.stats();
    return s ? formatPercent(s.byDecision[decision] ?? 0, s.total) : null;
  }

  private poll(): void {
    this.inFlight?.unsubscribe();
    this.inFlight = forkJoin({
      stats: this.api.stats(),
      events: this.api.events(EVENT_WINDOW),
    }).subscribe({
      next: ({ stats, events }) => {
        const previousMax = this.events()[0]?.sequence ?? 0;
        this.seenUpTo.set(this.loaded() ? previousMax : Number.MAX_SAFE_INTEGER);
        this.stats.set(stats);
        this.events.set([...events].reverse());
        this.problem.set(null);
        this.loaded.set(true);
        this.lastUpdated.set(new Date());
        this.schedule();
      },
      error: (error: unknown) => {
        this.problem.set(toApiProblem(error));
        this.schedule();
      },
    });
  }

  private schedule(): void {
    clearTimeout(this.timer);
    if (!this.paused()) {
      this.timer = setTimeout(() => this.poll(), POLL_INTERVAL_MS);
    }
  }
}
