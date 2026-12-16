import { ChangeDetectionStrategy, Component, computed, input } from '@angular/core';
import { Decision } from '../core/api.models';

/** APPROVE / REVIEW / DECLINE as a coloured label. */
@Component({
  selector: 'app-decision-pill',
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `<span [class]="tone()">{{ decision() }}</span>`,
})
export class DecisionPill {
  readonly decision = input.required<Decision>();
  protected readonly tone = computed(() => {
    switch (this.decision()) {
      case 'APPROVE':
        return 'pill ok';
      case 'REVIEW':
        return 'pill warn';
      default:
        return 'pill bad';
    }
  });
}
