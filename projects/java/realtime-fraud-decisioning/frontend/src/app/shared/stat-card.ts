// Angular dashboard card that shows a labelled figure with an optional hint.
//
// Author: Animesh Kumar Dubey

import { ChangeDetectionStrategy, Component, input } from '@angular/core';

/** A labelled figure for the dashboard. */
@Component({
  selector: 'app-stat-card',
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    <div class="label">{{ label() }}</div>
    <div class="value">{{ value() }}</div>
    @if (hint()) {
      <div class="hint">{{ hint() }}</div>
    }
    <ng-content />
  `,
  styles: `
    :host {
      display: block;
      padding: 16px 20px;
      border: 1px solid var(--app-border);
      border-radius: 12px;
      background: var(--mat-sys-surface-container-lowest, #fff);
    }
    .label {
      font-size: 13px;
      color: var(--app-muted);
      text-transform: uppercase;
      letter-spacing: 0.04em;
    }
    .value {
      margin-top: 6px;
      font-size: 26px;
      font-weight: 600;
      font-variant-numeric: tabular-nums;
    }
    .hint {
      margin-top: 4px;
      font-size: 13px;
      color: var(--app-muted);
    }
  `,
})
export class StatCard {
  readonly label = input.required<string>();
  readonly value = input.required<string>();
  readonly hint = input<string | null>(null);
}
