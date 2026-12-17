// Angular component that shows an API error with its HTTP status and title and
// an optional retry button.
//
// Author: Animesh Kumar Dubey

import { ChangeDetectionStrategy, Component, input, output } from '@angular/core';
import { MatButtonModule } from '@angular/material/button';
import { ApiProblem } from '../core/api-error';
import { Icon } from './icon';

/** An API error, shown inline with its HTTP status and problem title, and an optional retry button. */
@Component({
  selector: 'app-problem',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [Icon, MatButtonModule],
  template: `
    <div class="problem" role="alert">
      <app-icon name="error" [size]="22" />
      <div class="body">
        <div class="title">
          {{ title() }}
          @if (problem().status) {
            <span class="code">HTTP {{ problem().status }} · {{ problem().code }}</span>
          }
        </div>
        <div>{{ problem().message }}</div>
        @for (detail of problem().details; track $index) {
          <div class="detail">{{ detail }}</div>
        }
        @if (problem().retryAfterSeconds) {
          <div class="detail">Retry after {{ problem().retryAfterSeconds }} s.</div>
        }
      </div>
      @if (retryable()) {
        <button mat-stroked-button type="button" (click)="retry.emit()">Retry</button>
      }
    </div>
  `,
  styles: `
    .problem {
      display: flex;
      gap: 12px;
      align-items: flex-start;
      padding: 12px 16px;
      border-radius: 8px;
      border: 1px solid #fecaca;
      background: #fef2f2;
      color: #991b1b;
    }
    .body {
      flex: 1;
      display: grid;
      gap: 4px;
    }
    .title {
      font-weight: 600;
    }
    .code {
      margin-left: 8px;
      font-weight: 400;
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      font-size: 12px;
    }
    .detail {
      font-size: 13px;
    }
  `,
})
export class Problem {
  readonly problem = input.required<ApiProblem>();
  readonly title = input('Request failed');
  readonly retryable = input(false);
  readonly retry = output();
}
