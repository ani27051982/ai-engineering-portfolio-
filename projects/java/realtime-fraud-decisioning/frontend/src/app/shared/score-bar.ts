// Angular component that draws the model score on a track with approve, review
// and decline threshold bands.
//
// Author: Animesh Kumar Dubey

import { ChangeDetectionStrategy, Component, computed, input } from '@angular/core';
import { formatScore } from './format';

/**
 * The model score on a 0 to 1 track with the approve, review and decline bands drawn from the service's live
 * thresholds.
 */
@Component({
  selector: 'app-score-bar',
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    <span class="value">{{ label() }}</span>
    @if (hasBands()) {
      <span
        class="track"
        role="img"
        [attr.aria-label]="
          'Score ' + label() + ', review from ' + review() + ', decline from ' + decline()
        "
      >
        <span class="band approve" [style.width.%]="pct(review())"></span>
        <span class="band review" [style.width.%]="pct(decline()) - pct(review())"></span>
        <span class="band decline" [style.width.%]="100 - pct(decline())"></span>
        @if (hasScore()) {
          <span class="marker" [style.left.%]="pct(score())"></span>
        }
      </span>
    }
  `,
  styles: `
    :host {
      display: inline-flex;
      align-items: center;
      gap: 8px;
    }
    .value {
      min-width: 54px;
      font-variant-numeric: tabular-nums;
    }
    .track {
      position: relative;
      display: inline-flex;
      width: 96px;
      height: 8px;
      border-radius: 4px;
      overflow: visible;
    }
    .band {
      height: 100%;
    }
    .approve {
      background: #a7f3d0;
      border-radius: 4px 0 0 4px;
    }
    .review {
      background: #fde68a;
    }
    .decline {
      background: #fecaca;
      border-radius: 0 4px 4px 0;
    }
    .marker {
      position: absolute;
      top: -3px;
      width: 3px;
      height: 14px;
      margin-left: -1px;
      background: #111827;
      border-radius: 1px;
    }
  `,
})
export class ScoreBar {
  readonly score = input<number | null>(null);
  readonly review = input<number | null | undefined>(null);
  readonly decline = input<number | null | undefined>(null);
  protected readonly label = computed(() => formatScore(this.score()));
  protected readonly hasBands = computed(() => this.review() != null && this.decline() != null);
  protected readonly hasScore = computed(() => this.score() != null);

  protected pct(value: number | null | undefined): number {
    return Math.max(0, Math.min(1, value ?? 0)) * 100;
  }
}
