// Tests for useWidth: the fallback width where there is no ResizeObserver, and
// following the element's width where there is one.
//
// Author: Animesh Kumar Dubey

import { act, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { useWidth } from './scale';

function Probe() {
  const [ref, width] = useWidth<HTMLDivElement>(300);
  return (
    <div ref={ref} data-testid="probe">
      {width}
    </div>
  );
}

type Callback = (entries: { contentRect: { width: number } }[]) => void;

describe('useWidth', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('keeps the fallback where ResizeObserver is missing', () => {
    vi.stubGlobal('ResizeObserver', undefined);
    render(<Probe />);
    expect(screen.getByTestId('probe')).toHaveTextContent('300');
  });

  it('follows the observed width, ignores zero widths and disconnects on unmount', () => {
    let callback: Callback = () => undefined;
    const observe = vi.fn();
    const disconnect = vi.fn();
    vi.stubGlobal(
      'ResizeObserver',
      class {
        constructor(cb: Callback) {
          callback = cb;
        }
        observe = observe;
        disconnect = disconnect;
      },
    );
    const { unmount } = render(<Probe />);
    expect(observe).toHaveBeenCalledWith(screen.getByTestId('probe'));
    act(() => {
      callback([{ contentRect: { width: 512.6 } }]);
    });
    expect(screen.getByTestId('probe')).toHaveTextContent('513');
    act(() => {
      callback([{ contentRect: { width: 0 } }]);
    });
    expect(screen.getByTestId('probe')).toHaveTextContent('513');
    unmount();
    expect(disconnect).toHaveBeenCalled();
  });
});
