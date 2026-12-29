// Angular page for the analyst review queue, resolving REVIEW cases to APPROVE
// or DECLINE with a note.
//
// Author: Animesh Kumar Dubey

import { ChangeDetectionStrategy, Component, computed, inject, signal } from '@angular/core';
import { FormControl, ReactiveFormsModule, Validators } from '@angular/forms';
import { MatButtonModule } from '@angular/material/button';
import { MatButtonToggleModule } from '@angular/material/button-toggle';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatProgressBarModule } from '@angular/material/progress-bar';
import { RouterLink } from '@angular/router';
import { ApiProblem, toApiProblem } from '../../core/api-error';
import { Decision, ReviewCase, ReviewStatus } from '../../core/api.models';
import { FraudApi } from '../../core/fraud-api.service';
import { Session } from '../../core/session';
import { DecisionPill } from '../../shared/decision-pill';
import { formatMoney, formatTime } from '../../shared/format';
import { Icon } from '../../shared/icon';
import { PageHeader } from '../../shared/page-header';
import { Problem } from '../../shared/problem';
import { ReasonList } from '../../shared/reason-list';
import { ScoreBar } from '../../shared/score-bar';

/** Longest analyst note the service accepts (ReviewController.ResolveRequest). */
export const MAX_NOTE_CHARS = 500;

/**
 * The analyst review queue: transactions decided REVIEW, oldest first, resolved to APPROVE or DECLINE with a note
 * through POST /v1/reviews/{id}/resolve.
 */
@Component({
  selector: 'app-reviews-page',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    ReactiveFormsModule,
    MatButtonModule,
    MatButtonToggleModule,
    MatFormFieldModule,
    MatInputModule,
    MatProgressBarModule,
    RouterLink,
    DecisionPill,
    Icon,
    PageHeader,
    Problem,
    ReasonList,
    ScoreBar,
  ],
  templateUrl: './reviews.html',
  styleUrl: './reviews.scss',
})
export class ReviewsPage {
  private readonly api = inject(FraudApi);
  protected readonly session = inject(Session);

  protected readonly status = signal<ReviewStatus>('PENDING');
  protected readonly cases = this.api.reviewsResource(this.status);
  protected readonly model = this.api.modelResource();
  protected readonly rows = computed(() => this.cases.value() ?? []);
  protected readonly listProblem = computed(() => {
    const e = this.cases.error();
    return e ? toApiProblem(e) : null;
  });

  protected readonly selectedId = signal<string | null>(null);
  protected readonly selected = computed(
    () => this.rows().find((c) => c.id === this.selectedId()) ?? null,
  );

  protected readonly maxNote = MAX_NOTE_CHARS;
  protected readonly note = new FormControl('', {
    nonNullable: true,
    validators: [Validators.maxLength(MAX_NOTE_CHARS)],
  });
  protected readonly resolving = signal(false);
  protected readonly resolveProblem = signal<ApiProblem | null>(null);
  protected readonly resolved = signal<ReviewCase | null>(null);

  protected readonly fmt = { formatMoney, formatTime };

  protected showStatus(status: ReviewStatus): void {
    this.status.set(status);
    this.close();
  }

  protected open(item: ReviewCase): void {
    this.selectedId.set(item.id);
    this.note.reset();
    this.resolveProblem.set(null);
    this.resolved.set(null);
  }

  protected close(): void {
    this.selectedId.set(null);
    this.resolveProblem.set(null);
  }

  protected resolve(outcome: Exclude<Decision, 'REVIEW'>): void {
    const item = this.selected();
    if (!item || this.resolving() || this.note.invalid) {
      this.note.markAsTouched();
      return;
    }
    this.resolving.set(true);
    this.resolveProblem.set(null);
    this.api.resolveReview(item.id, outcome, this.note.value.trim()).subscribe({
      next: (updated) => {
        this.resolving.set(false);
        this.resolved.set(updated);
        this.selectedId.set(null);
        this.cases.reload();
      },
      error: (error: unknown) => {
        this.resolving.set(false);
        const problem = toApiProblem(error);
        this.resolveProblem.set(problem);
        // 409: another analyst resolved it first; 404: it is gone. Either way the list is stale.
        if (problem.status === 409 || problem.status === 404) {
          this.cases.reload();
        }
      },
    });
  }
}
