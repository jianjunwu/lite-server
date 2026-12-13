import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { App as AntdApp } from 'antd';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, describe, expect, it, vi } from 'vitest';
import '../i18n';
import { modelOps } from '../api/mutations';
import type { VersionInfo } from '../api/types';
import { RoutingEditor } from '../components/RoutingEditor';
import { InstanceProvider } from '../context/InstanceContext';

vi.mock('../api/mutations', async (importOriginal) => {
  const mod = await importOriginal<typeof import('../api/mutations')>();
  return {
    ...mod,
    modelOps: { ...mod.modelOps, setRouting: vi.fn().mockResolvedValue({ success: true }) },
  };
});

const setRouting = vi.mocked(modelOps.setRouting);

function version(version: string, weight: number): VersionInfo {
  return {
    version,
    status: 'READY',
    active: false,
    weight,
    workers: { ready: 1, total: 1 },
    loaded_at: null,
  };
}

function editorTree(model: string, versions: VersionInfo[]) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return (
    <MemoryRouter initialEntries={['/?i=prod']}>
      <QueryClientProvider client={queryClient}>
        <AntdApp>
          <InstanceProvider>
            <RoutingEditor model={model} versions={versions} onClose={() => {}} />
          </InstanceProvider>
        </AntdApp>
      </QueryClientProvider>
    </MemoryRouter>
  );
}

const inputValues = () =>
  screen.getAllByRole('spinbutton').map((el) => (el as HTMLInputElement).value);

afterEach(() => {
  setRouting.mockClear();
});

describe('RoutingEditor model switch', () => {
  const modelA = [version('v1', 70), version('v2', 30)];
  const modelB = [version('v1', 20), version('v2', 80)];

  it('should_resync_weights_when_the_model_and_versions_change', () => {
    const { rerender } = render(editorTree('alpha', modelA));
    expect(inputValues()).toEqual(['70', '30']);

    // Same route, different model: the editor must not keep A's draft.
    rerender(editorTree('beta', modelB));
    expect(inputValues()).toEqual(['20', '80']);
  });

  it('should_apply_the_new_models_weights_with_its_own_before_values', async () => {
    const { rerender } = render(editorTree('alpha', modelA));
    rerender(editorTree('beta', modelB));

    const inputs = screen.getAllByRole('spinbutton');
    // Resync from B's 20/80, not A's 70/30.
    fireEvent.change(inputs[0], { target: { value: '10' } });
    fireEvent.change(inputs[1], { target: { value: '90' } });

    fireEvent.click(screen.getByRole('button', { name: 'Apply' }));
    const dialog = await screen.findByRole('dialog');
    // The diff's "before" side must describe B, or the confirm misreports it.
    expect(dialog).toHaveTextContent('v1: 20% → 10%');
    expect(dialog).toHaveTextContent('v2: 80% → 90%');

    fireEvent.click(within(dialog).getByRole('button', { name: 'Apply' }));
    await waitFor(() => expect(setRouting).toHaveBeenCalledWith('prod', 'beta', { v1: 10, v2: 90 }));
  });
});
