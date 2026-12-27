// Chat playground page that sends requests as the tenant and shows provider,
// tokens and cost.
//
// Author: Animesh Kumar Dubey

import {
  ChangeDetectionStrategy,
  Component,
  DestroyRef,
  computed,
  effect,
  inject,
  signal,
} from '@angular/core';
import { FormsModule } from '@angular/forms';
import { MatButtonModule } from '@angular/material/button';
import { MatCheckboxModule } from '@angular/material/checkbox';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatProgressBarModule } from '@angular/material/progress-bar';
import { MatSelectModule } from '@angular/material/select';
import { MatSlideToggleModule } from '@angular/material/slide-toggle';
import { Subscription } from 'rxjs';
import { ApiProblem, toApiProblem } from '../../core/api-error';
import { ChatMessage, ChatResponse } from '../../core/api.models';
import { GatewayApi } from '../../core/gateway-api.service';
import { formatInt, formatUsd, isStandIn } from '../../shared/format';
import { Icon } from '../../shared/icon';
import { PageHeader } from '../../shared/page-header';
import { Problem } from '../../shared/problem';

/** Cost of the last request as found in the usage ledger, which may trail the response. */
export type CostLookup =
  | { state: 'idle' }
  | { state: 'looking' }
  | { state: 'found'; usd: number }
  | { state: 'pending' }
  | { state: 'unavailable' };

const COST_LOOKUP_RETRIES = 2;
const COST_LOOKUP_DELAY_MS = 1500;

/**
 * Sends chat requests through the gateway as the connected tenant and shows how each was served: provider,
 * fallback attempts, cache, tokens, cost, RAG sources and tool calls.
 */
@Component({
  selector: 'app-playground-page',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    FormsModule,
    MatButtonModule,
    MatCheckboxModule,
    MatFormFieldModule,
    MatInputModule,
    MatProgressBarModule,
    MatSelectModule,
    MatSlideToggleModule,
    Icon,
    PageHeader,
    Problem,
  ],
  templateUrl: './playground.html',
  styleUrl: './playground.scss',
})
export class PlaygroundPage {
  private readonly api = inject(GatewayApi);
  private readonly destroyRef = inject(DestroyRef);

  protected readonly tenant = this.api.tenantResource();
  protected readonly tenantProblem = computed(() => {
    const error = this.tenant.error();
    return error ? toApiProblem(error) : null;
  });

  protected readonly model = signal('');
  protected readonly tools = signal<string[]>([]);
  protected readonly useRag = signal(false);
  protected readonly systemPrompt = signal('');
  protected readonly draft = signal('');

  /** The conversation sent with each request (system prompt excluded). */
  protected readonly history = signal<ChatMessage[]>([]);
  protected readonly sending = signal(false);
  protected readonly problem = signal<ApiProblem | null>(null);
  protected readonly response = signal<ChatResponse | null>(null);
  protected readonly cost = signal<CostLookup>({ state: 'idle' });

  protected readonly fmt = { formatInt, formatUsd, isStandIn };

  /** A fallback happened when the serving attempt was not the first one tried. */
  protected readonly fallback = computed(() => {
    const attempts = this.response()?.attempts ?? [];
    return (
      attempts.length > 1 && attempts.some((a) => a.outcome === 'FAILED' || a.outcome === 'TIMEOUT')
    );
  });

  protected readonly costUsd = computed(() => {
    const c = this.cost();
    return c.state === 'found' ? c.usd : null;
  });

  protected readonly canSend = computed(
    () => !this.sending() && this.model() !== '' && this.draft().trim().length > 0,
  );

  private inFlight?: Subscription;
  private costTimer?: ReturnType<typeof setTimeout>;

  constructor() {
    // Default to the first allowed model once the tenant profile arrives.
    effect(() => {
      const models = this.tenant.value()?.allowedModels ?? [];
      if (models.length && !models.includes(this.model())) {
        this.model.set(models.includes('fast') ? 'fast' : models[0]);
      }
    });
    this.destroyRef.onDestroy(() => {
      this.inFlight?.unsubscribe();
      clearTimeout(this.costTimer);
    });
  }

  protected toggleTool(tool: string, on: boolean): void {
    this.tools.update((current) =>
      on ? [...new Set([...current, tool])] : current.filter((t) => t !== tool),
    );
  }

  protected onKeydown(event: KeyboardEvent): void {
    if (event.key === 'Enter' && (event.ctrlKey || event.metaKey)) {
      event.preventDefault();
      this.send();
    }
  }

  protected send(): void {
    if (!this.canSend()) {
      return;
    }
    const user: ChatMessage = { role: 'user', content: this.draft().trim() };
    const system = this.systemPrompt().trim();
    const messages: ChatMessage[] = [
      ...(system ? [{ role: 'system' as const, content: system }] : []),
      ...this.history(),
      user,
    ];
    this.sending.set(true);
    this.problem.set(null);
    clearTimeout(this.costTimer);
    this.inFlight = this.api
      .chat({ model: this.model(), messages, useRag: this.useRag(), tools: this.tools() })
      .subscribe({
        next: (response) => {
          this.sending.set(false);
          this.response.set(response);
          // The gateway refuses messages without text, so an empty answer (a filtered or cut-off one)
          // must not enter the history; the message stays in the box to be sent again.
          if (response.content?.trim()) {
            this.history.update((h) => [
              ...h,
              user,
              { role: 'assistant', content: response.content },
            ]);
            this.draft.set('');
          }
          this.lookupCost(response.id, 0);
        },
        error: (error: unknown) => {
          this.sending.set(false);
          this.problem.set(toApiProblem(error));
        },
      });
  }

  protected clear(): void {
    this.history.set([]);
    this.response.set(null);
    this.problem.set(null);
    this.cost.set({ state: 'idle' });
    clearTimeout(this.costTimer);
  }

  /**
   * The chat response carries tokens but not cost; the cost is in the usage ledger. With Postgres and Kafka the
   * ledger is written asynchronously, so a missing record is retried briefly before being reported as pending.
   */
  private lookupCost(requestId: string, attempt: number): void {
    this.cost.set({ state: 'looking' });
    this.api.recentRecords(25).subscribe({
      next: (records) => {
        if (this.response()?.id !== requestId) {
          return;
        }
        const record = records.find((r) => r.requestId === requestId);
        if (record) {
          this.cost.set({ state: 'found', usd: record.costUsd });
        } else if (attempt < COST_LOOKUP_RETRIES) {
          this.costTimer = setTimeout(
            () => this.lookupCost(requestId, attempt + 1),
            COST_LOOKUP_DELAY_MS,
          );
        } else {
          this.cost.set({ state: 'pending' });
        }
      },
      error: () => this.cost.set({ state: 'unavailable' }),
    });
  }
}
