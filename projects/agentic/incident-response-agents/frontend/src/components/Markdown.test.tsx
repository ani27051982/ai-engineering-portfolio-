// Tests that the Markdown component renders headings, lists and inline code and
// never injects raw HTML.
//
// Author: Animesh Kumar Dubey

import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { Markdown } from './Markdown';

describe('Markdown', () => {
  it('renders headings, lists and paragraphs, and never raw HTML', () => {
    render(
      <Markdown
        text={
          '# Title\n\n## Impact\nLine one\nline two\n\n- a `code` item\n- <img src=x onerror=alert(1)>\n'
        }
      />,
    );
    expect(screen.getByRole('heading', { level: 2, name: 'Title' })).toBeInTheDocument();
    expect(screen.getByRole('heading', { level: 3, name: 'Impact' })).toBeInTheDocument();
    expect(screen.getByText('Line one line two')).toBeInTheDocument();
    expect(screen.getAllByRole('listitem')).toHaveLength(2);
    expect(screen.getByText('code').tagName).toBe('CODE');
    expect(screen.getByText('<img src=x onerror=alert(1)>')).toBeInTheDocument();
    expect(document.querySelector('img')).toBeNull();
  });
});
