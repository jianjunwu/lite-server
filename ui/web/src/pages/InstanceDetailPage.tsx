import { useMemo, useState } from 'react';
import { Alert, Button, Card, Col, Collapse, Empty, Input, Row, Tabs, Tag, Typography } from 'antd';
import { DashboardOutlined, ReloadOutlined, SearchOutlined, SettingOutlined, TableOutlined, UploadOutlined } from '@ant-design/icons';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link, useNavigate, useParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { ApiError, apiFetch } from '../api/client';
import { useHealthSummary, useInstances, useModels, useRepositoryDrift, useServerInfo, useTimelineAll } from '../api/hooks';
import { useServerConfig } from '../api/config';
import { roleAtLeast } from '../api/auth';
import { useAuth } from '../context/AuthContext';
import type { ModelListItem, RepositoryDriftResponse } from '../api/types';
import { PageHeader } from '../components/PageHeader';
import { AcceleratorPanel } from '../components/AcceleratorPanel';
import { ModelGlyph } from '../components/ModelGlyph';
import { StatNum } from '../components/StatNum';
import { StatusBadge } from '../components/StatusBadge';
import { UploadDrawer } from '../components/UploadDrawer';
import { groupServerConfig, sourceTagColor } from '../components/config/serverConfigSchema';
import { formatBytes } from '../components/format';
import { useNeutrals } from '../context/ThemeModeContext';
import { MONO_FONT, TYPE, dataTextStyle } from '../theme';
import { SPACE } from '../tokens';

type ProbeName = 'livez' | 'readyz' | 'startupz';

/** Step far beyond any retention window: the server answers with only the
 * freshest point — all the overview stats below ever read. */
const LATEST_POINT_STEP = 1_000_000;

/** Probe result: 'ok' (2xx), 'fail' (HTTP error, e.g. 503 draining), or
 * 'unreachable' (network/BFF-level failure). */
function useProbe(instanceId: string | null, name: ProbeName) {
  return useQuery({
    queryKey: [instanceId, 'probe', name],
    queryFn: async (): Promise<'ok' | 'fail'> => {
      try {
        await apiFetch(instanceId!, `/${name}`);
        return 'ok';
      } catch (err) {
        if (err instanceof ApiError && err.status > 0 && err.status !== 502) return 'fail';
        throw err;
      }
    },
    enabled: instanceId !== null,
    refetchInterval: 10_000,
    retry: 0,
  });
}

function formatValue(v: unknown): string {
  if (v === null || v === undefined) return '-';
  if (typeof v === 'object') return JSON.stringify(v);
  return String(v);
}

/** read-only config tab: search + per-section grouped rows, each
 * `path | value | source badge`. Secrets arrive redacted. */
function ConfigTab({ instanceId, active = true }: { instanceId: string; active?: boolean }) {
  const { t } = useTranslation();
  const neutrals = useNeutrals();
  const query = useServerConfig(instanceId, active);
  const [filter, setFilter] = useState('');

  const groups = useMemo(() => {
    if (!query.data) return [];
    const all = groupServerConfig(query.data.config, query.data.sources, query.data.redacted);
    const q = filter.trim().toLowerCase();
    if (!q) return all;
    return all
      .map((g) => ({ ...g, rows: g.rows.filter((r) => r.path.toLowerCase().includes(q)) }))
      .filter((g) => g.rows.length > 0);
  }, [query.data, filter]);

  if (query.isError) {
    // 404 on instances predating the endpoint; anything else (unreachable, 401 without
    // an admin key) gets the same degraded copy — the rest of the page works.
    return <Empty description={t('instance.config.unsupported')} />;
  }

  return (
    <Card size="small" loading={query.isLoading}>
      <Input
        allowClear
        prefix={<SearchOutlined style={{ color: neutrals.textSecondary }} />}
        placeholder={t('instance.config.searchPlaceholder')}
        style={{ maxWidth: 320, marginBottom: SPACE[3], fontFamily: MONO_FONT }}
        value={filter}
        onChange={(e) => setFilter(e.target.value)}
      />
      {query.data && groups.length === 0 && (
        <Empty
          description={
            filter.trim() ? t('instance.config.noMatch', { query: filter.trim() }) : t('instance.config.empty')
          }
        />
      )}
      <Collapse
        ghost
        defaultActiveKey={groups.map((g) => g.key)}
        items={groups.map((g) => ({
          key: g.key,
          label: t(`instance.config.groups.${g.key}`, { defaultValue: g.key }),
          children: (
            <div style={{ display: 'flex', flexDirection: 'column', gap: SPACE[2] }}>
              {g.rows.map((row) => (
                <div
                  key={row.path}
                  style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'baseline', gap: SPACE[4] }}
                >
                  <span style={{ fontFamily: MONO_FONT, fontSize: TYPE.secondary }}>{row.path}</span>
                  <span style={{ display: 'inline-flex', alignItems: 'center', gap: SPACE[2], minWidth: 0 }}>
                    <span
                      style={{
                        ...dataTextStyle,
                        fontSize: TYPE.secondary,
                        textAlign: 'right',
                        wordBreak: 'break-all',
                      }}
                    >
                      {row.redacted ? '••••••' : formatValue(row.value)}
                    </span>
                    <Tag color={sourceTagColor(row.source)} style={{ marginInlineEnd: 0 }}>
                      {t(`instance.config.source.${row.source}`)}
                    </Tag>
                  </span>
                </div>
              ))}
            </div>
          ),
        }))}
      />
    </Card>
  );
}

function tabLabel(icon: React.ReactNode, text: string) {
  return (
    <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
      {icon}
      {text}
    </span>
  );
}

/** Config↔disk drift: counts plus the model/version rows behind them.
 * Compact by design — the report is a decision aid, not a work queue. */
function DriftSection({ data }: { data?: RepositoryDriftResponse }) {
  const { t } = useTranslation();
  const neutrals = useNeutrals();
  const missing = data?.configured_missing ?? [];
  const unconfigured = data?.on_disk_unconfigured ?? [];
  const inSync = missing.length === 0 && unconfigured.length === 0;

  const heading = (text: string) => (
    <div
      style={{
        fontSize: TYPE.eyebrow,
        fontWeight: 600,
        textTransform: 'uppercase',
        letterSpacing: '0.08em',
        color: neutrals.textSecondary,
        marginBottom: SPACE[2],
      }}
    >
      {text}
    </div>
  );

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: SPACE[4] }}>
      <div style={{ display: 'flex', gap: SPACE[7], flexWrap: 'wrap' }}>
        <StatNum label={t('instance.detail.drift.configuredMissing')} value={missing.length} />
        <StatNum label={t('instance.detail.drift.onDiskUnconfigured')} value={unconfigured.length} />
      </div>
      {inSync ? (
        <Typography.Text type="secondary">{t('instance.detail.drift.empty')}</Typography.Text>
      ) : (
        <Row gutter={[SPACE[5], SPACE[4]]}>
          <Col xs={24} md={12}>
            {heading(t('instance.detail.drift.configuredMissing'))}
            {missing.length === 0 ? (
              <Typography.Text type="secondary">-</Typography.Text>
            ) : (
              <div style={{ display: 'flex', flexDirection: 'column', gap: SPACE[2] }}>
                {missing.map((e) => (
                  <span
                    key={`${e.model}/${e.version}`}
                    style={{ ...dataTextStyle, fontSize: TYPE.secondary }}
                  >
                    {e.model} / {e.version}
                  </span>
                ))}
              </div>
            )}
          </Col>
          <Col xs={24} md={12}>
            {heading(t('instance.detail.drift.onDiskUnconfigured'))}
            {unconfigured.length === 0 ? (
              <Typography.Text type="secondary">-</Typography.Text>
            ) : (
              <div style={{ display: 'flex', flexDirection: 'column', gap: SPACE[2] }}>
                {unconfigured.map((e) => (
                  <div
                    key={`${e.model}/${e.version}`}
                    style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'baseline', gap: SPACE[3] }}
                  >
                    <span style={{ ...dataTextStyle, fontSize: TYPE.secondary }}>
                      {e.model} / {e.version}
                    </span>
                    <span style={{ display: 'inline-flex', alignItems: 'center', gap: SPACE[2] }}>
                      {e.ensemble_referenced && (
                        <Tag color="warning" style={{ marginInlineEnd: 0 }}>
                          {t('instance.detail.drift.ensembleReferenced')}
                        </Tag>
                      )}
                      <span style={{ fontSize: TYPE.secondary, color: neutrals.textSecondary }}>
                        {formatBytes(e.size_bytes)}
                      </span>
                    </span>
                  </div>
                ))}
              </div>
            )}
          </Col>
        </Row>
      )}
    </div>
  );
}

/** Instance detail page. The instance comes from the :id
 * route param and is fixed for the whole page — links out pin ?i={id}. */
export function InstanceDetailPage() {
  const { t } = useTranslation();
  const { id = '' } = useParams();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { user } = useAuth();
  const neutrals = useNeutrals();
  const [tab, setTab] = useState('overview');
  const [uploadOpen, setUploadOpen] = useState(false);

  const instancesQuery = useInstances();
  const instance = (instancesQuery.data?.instances ?? []).find((i) => i.id === id);
  // Uploads are operator-gated on the effective role of THIS instance
  // (the ?i= current instance may differ from the :id detail).
  const canUpload = roleAtLeast(
    instance?.effective_role ?? user?.role ?? 'viewer',
    'operator',
  );
  // Drift is an admin-only report; viewers skip the poll entirely.
  const isAdmin = roleAtLeast(instance?.effective_role ?? user?.role ?? 'viewer', 'admin');
  const infoQuery = useServerInfo(id);
  const modelsQuery = useModels(id);
  const healthQuery = useHealthSummary(id);
  const driftQuery = useRepositoryDrift(id, 10_000, isAdmin);
  const timelineQuery = useTimelineAll(id, 5_000, LATEST_POINT_STEP);
  const livez = useProbe(id, 'livez');
  const readyz = useProbe(id, 'readyz');
  const startupz = useProbe(id, 'startupz');

  const probes = [
    { name: 'livez' as const, query: livez },
    { name: 'readyz' as const, query: readyz },
    { name: 'startupz' as const, query: startupz },
  ];

  // Last timeline point per snapshot: rss_mb is per model/version (summed
  // over the version's live workers), so the instance-level number is the
  // cross-version sum of latest points; cpu_percent is process-level (one
  // value per tick — any defined point is the same value); active streams
  // aggregate across models.
  const lastPoints = useMemo(
    () =>
      (timelineQuery.data?.snapshots ?? [])
        .map((s) => s.entries[s.entries.length - 1])
        .filter((p) => p !== undefined),
    [timelineQuery.data],
  );
  const anyRss = lastPoints.some((p) => p.rss_mb != null);
  const rssMb = anyRss ? lastPoints.reduce((sum, p) => sum + (p.rss_mb ?? 0), 0) : undefined;
  const cpuPercent = lastPoints.map((p) => p.cpu_percent).find((v) => v != null);
  const activeStreams =
    lastPoints.length > 0
      ? lastPoints.reduce((sum, p) => sum + (p.active_streams ?? 0), 0)
      : undefined;

  if (!instancesQuery.isLoading && !instance) {
    return (
      <div style={{ display: 'flex', flexDirection: 'column', gap: SPACE[5] }}>
        <PageHeader
          title={id}
          breadcrumb={[{ title: t('nav.instances'), href: '/instances' }, { title: id }]}
        />
        <Card size="small">
          <Empty description={t('instance.detail.notFound')} />
        </Card>
      </div>
    );
  }

  const online = !infoQuery.isError;
  const loadedCount = infoQuery.data?.loaded_models.length;
  const statement = online
    ? [
        t('instance.detail.online'),
        infoQuery.data ? `v${infoQuery.data.version}` : null,
        loadedCount !== undefined ? t('instance.detail.modelsLoaded', { count: loadedCount }) : null,
      ]
        .filter(Boolean)
        .join(' · ')
    : `${t('instance.detail.offline')} · ${instance?.base_url ?? id}`;

  const models: ModelListItem[] = modelsQuery.data?.models ?? [];

  // /v2/models returns one row per (model, version); the grid is one
  // card per model, so dedupe by name.
  const uniqueModels = [...new Map(models.map((m) => [m.name, m])).values()];

  // model entry cards: the /v2/models row carries name,
  // loaded version, status, type and total workers; health adds the version
  // count and active version. Ready/total worker split lives on the version
  // layer (VersionInfo), not at instance level.
  const healthModels = healthQuery.data?.models ?? [];
  const modelEntries = uniqueModels.map((m) => {
    const h = healthModels.find((hm) => hm.name === m.name);
    return {
      name: m.name,
      modelType: m.model_type,
      status: m.status,
      activeVersion: h?.active_version ?? m.version,
      versionCount: h ? h.versions.length : 1,
      workerCount: h ? h.versions.reduce((sum, v) => sum + v.workers, 0) : m.workers,
    };
  });

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: SPACE[5] }}>
      <PageHeader
        breadcrumb={[{ title: t('nav.instances'), href: '/instances' }, { title: instance?.name ?? id }]}
        title={instance?.name ?? id}
        subtitle={statement}
        extra={
          <span style={{ display: 'inline-flex', gap: SPACE[2] }}>
            {canUpload && (
              <Button type="primary" icon={<UploadOutlined />} onClick={() => setUploadOpen(true)}>
                {t('upload.title')}
              </Button>
            )}
            <Button
              size="small"
              icon={<ReloadOutlined />}
              onClick={() => queryClient.invalidateQueries({ queryKey: [id] })}
            >
              {t('common.refresh')}
            </Button>
          </span>
        }
      />

      {!online && (
        <Alert type="warning" showIcon message={t('instance.detail.unreachable')} />
      )}

      <Tabs
        activeKey={tab}
        onChange={setTab}
        items={[
          {
            key: 'overview',
            label: tabLabel(<TableOutlined aria-hidden />, t('instance.detail.tabs.overview')),
            children: (
              <div style={{ display: 'flex', flexDirection: 'column', gap: SPACE[5] }}>
                <Card size="small">
                  <div style={{ display: 'flex', gap: SPACE[7], flexWrap: 'wrap' }}>
                    <StatNum
                      label={t('instance.detail.stats.version')}
                      value={infoQuery.data ? `v${infoQuery.data.version}` : '-'}
                    />
                    <StatNum
                      label={t('instance.detail.stats.modelsLoaded')}
                      value={loadedCount ?? '-'}
                    />
                    <StatNum
                      label={t('instance.detail.stats.rss')}
                      value={rssMb != null ? Math.round(rssMb) : '-'}
                      unit={rssMb != null ? 'MB' : undefined}
                    />
                    <StatNum
                      label={t('instance.detail.stats.cpu')}
                      value={cpuPercent != null ? cpuPercent.toFixed(1) : '-'}
                      unit={cpuPercent != null ? '%' : undefined}
                    />
                    <StatNum
                      label={t('instance.detail.stats.activeStreams')}
                      value={activeStreams ?? '-'}
                    />
                  </div>
                </Card>

                <Card size="small" title={t('instance.detail.probes.title')}>
                  <div style={{ display: 'flex', gap: SPACE[7], flexWrap: 'wrap' }}>
                    {probes.map(({ name, query }) => (
                      <span key={name} style={{ display: 'inline-flex', alignItems: 'center', gap: SPACE[2] }}>
                        <span style={{ fontFamily: MONO_FONT, fontSize: TYPE.secondary }}>{name}</span>
                        {query.isError ? (
                          <StatusBadge status="offline" text="-" />
                        ) : query.data === 'ok' ? (
                          <StatusBadge status="ready" text="ok" />
                        ) : query.data === 'fail' ? (
                          <StatusBadge status="failed" text="fail" />
                        ) : (
                          <Typography.Text type="secondary" style={{ fontSize: TYPE.secondary }}>…</Typography.Text>
                        )}
                      </span>
                    ))}
                  </div>
                </Card>

                {isAdmin && (
                  <Card size="small" title={t('instance.detail.drift.title')} loading={driftQuery.isLoading}>
                    {driftQuery.isError ? (
                      <Typography.Text type="secondary">
                        {t('instance.detail.drift.unsupported')}
                      </Typography.Text>
                    ) : (
                      <DriftSection data={driftQuery.data} />
                    )}
                  </Card>
                )}

                <Card size="small" title={t('instance.detail.models.title')} loading={modelsQuery.isLoading}>
                  {modelEntries.length === 0 ? (
                    <Empty description={t('instance.detail.models.empty')} />
                  ) : (
                    <Row gutter={[SPACE[4], SPACE[4]]}>
                      {modelEntries.map((m) => (
                        <Col xs={24} sm={12} xl={8} key={m.name}>
                          <Link to={`/models/${encodeURIComponent(m.name)}?i=${encodeURIComponent(id)}`}>
                            <Card size="small" className="lift" hoverable>
                              <div style={{ display: 'flex', gap: SPACE[3], alignItems: 'center', minWidth: 0 }}>
                                <ModelGlyph name={m.name} type={m.modelType} />
                                <div style={{ flex: 1, minWidth: 0 }}>
                                  <div style={{ display: 'flex', alignItems: 'center', gap: SPACE[2] }}>
                                    <span style={{ fontWeight: 600, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                                      {m.name}
                                    </span>
                                    <StatusBadge status={m.status} />
                                  </div>
                                  <div style={{ fontSize: TYPE.secondary, color: neutrals.textSecondary }}>
                                    <span style={dataTextStyle}>{m.activeVersion}</span>
                                    <span> · {t('instance.detail.models.counts', { versions: m.versionCount, workers: m.workerCount })}</span>
                                  </div>
                                </div>
                              </div>
                            </Card>
                          </Link>
                        </Col>
                      ))}
                    </Row>
                  )}
                </Card>
              </div>
            ),
          },
          {
            key: 'config',
            label: tabLabel(<SettingOutlined aria-hidden />, t('instance.detail.tabs.config')),
            // Same active-only gate as the accelerator pane below.
            children: <ConfigTab instanceId={id} active={tab === 'config'} />,
          },
          {
            key: 'accelerator',
            label: tabLabel(<DashboardOutlined aria-hidden />, t('instance.detail.tabs.accelerator')),
            // active-only polling: antd keeps an activated pane mounted, so
            // the gate must be explicit or polling continues while hidden.
            children: <AcceleratorPanel instanceId={id} active={tab === 'accelerator'} />,
          },
        ]}
      />

      <UploadDrawer
        open={uploadOpen}
        onClose={() => setUploadOpen(false)}
        existingModels={uniqueModels.map((m) => m.name)}
        instanceId={id}
      />
    </div>
  );
}
