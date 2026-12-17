// Angular component that lists reason codes as chips, rule and fallback hits
// first, then model contributions.
//
// Author: Animesh Kumar Dubey

import { ChangeDetectionStrategy, Component, computed, input } from '@angular/core';
import { describeReason } from '../core/reasons';

/**
 * Reason codes as chips: hard rule and fallback rule hits first (outlined in red or amber), then the model's top
 * contributions. The code itself is in the tooltip and the accessible name.
 */
@Component({
  selector: 'app-reason-list',
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    @for (r of items(); track r.code) {
      <span [class]="'reason ' + r.kind" [title]="r.code">
        @if (r.kind === 'rule') {
          <strong>Rule</strong>
        } @else if (r.kind === 'fallback') {
          <strong>Fallback</strong>
        }
        {{ compact() ? r.code : r.label }}
      </span>
    } @empty {
      <span class="muted">none</span>
    }
  `,
  styles: `
    :host {
      display: flex;
      flex-wrap: wrap;
      gap: 4px;
    }
    .reason {
      display: inline-flex;
      gap: 4px;
      padding: 1px 8px;
      border-radius: 6px;
      font-size: 12px;
      background: #f3f4f6;
      color: #374151;
      border: 1px solid transparent;
    }
    .reason.rule {
      background: #fef2f2;
      color: var(--app-bad);
      border-color: #fecaca;
    }
    .reason.fallback,
    .reason.system {
      background: #fffbeb;
      color: var(--app-warn);
      border-color: #fde68a;
    }
  `,
})
export class ReasonList {
  readonly reasons = input.required<readonly string[]>();
  /** Show the raw codes instead of labels (dense tables). */
  readonly compact = input(false);
  protected readonly items = computed(() => {
    const order = { rule: 0, fallback: 1, system: 2, model: 3 };
    return this.reasons()
      .map(describeReason)
      .map((r, i) => ({ ...r, i }))
      .sort((a, b) => order[a.kind] - order[b.kind] || a.i - b.i);
  });
}
