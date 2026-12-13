import { Card, Descriptions, Empty, Select, Typography } from 'antd';
import { useState } from 'react';
import { Link, useNavigate, useParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { useInstance } from '../context/InstanceContext';
import { useInstanceLink } from '../context/useInstanceLink';
import { useCanInstance } from '../context/useEffectiveRole';
import {
  useHealthSummary,
  useInstanceName,
  useMergedVersions,
  useModelHealth,
  useModelReady,
  useTimeline,
  useWorkerLogs,
} from '../api/hooks';
import { useModelConfig } from '../api/config';
import { ApiError } from '../api/client';
import { ConfigEditor } from '../components/config/ConfigEditor';
import { StatusBadge } from '../components/StatusBadge';
import { WorkerMatrix } from '../components/WorkerMatrix';
import { ChartCard } from '../components/ChartCard';
import { EChart } from '../components/EChart';
import { PageHeader } from '../components/PageHeader';
import { QueryError } from '../components/QueryError';
import { Reveal } from '../components/PageHero';
import { StatNum } from '../components/StatNum';
import { VersionActions } from '../components/VersionActions';
import { buildTimelineOption } from '../components/timelineChart';
import { useChartColors, useNeutrals } from '../context/ThemeModeContext';
import { formatAge, formatMs, formatNumber } from '../components/format';
import { dataTextStyle, STATUS_COLORS, TYPE } from '../theme';
import { SPACE } from '../tokens';

function logLevelColor(level: string): string | undefined {
  switch (level) {
    case 'ERROR':
      return STATUS_COLORS.error;
    case 'WARN':
      return STATUS_COLORS.warning;
    case 'DEBUG':
      return STATUS_COLORS.offline;
    default:
      return undefined;
  }
}

export function VersionDetailPage() {
  const { t } = useTranslation();
  const { name = '', version = '' } = useParams();
  const navigate = useNavigate();
  const { instanceId } = useInstance();
  const ilink = useInstanceLink();
  const instName = useInstanceName(instanceId);
  const can = useCanInstance();

  const chartColors = useChartColors();
  const neutrals = useNeutrals();
  const merged = useMergedVersions(instanceId, name);
  const info = merged.versions.find((v) => v.version === version);
  // An unknown/stale deep link has no version info; treat it as unloaded and
  // as not found once the merge settles. `info?.loaded !== false` alone would
  // mark `undefined` as loaded and poll every version endpoint forever.
  const settled = !merged.isLoading;
  const isLoaded = info !== undefined && info.loaded !== false;
  // Wait for an instance pin too: before the layout defaults `?i=`, every
  // lookup is empty and a not-found flash would be wrong.
  const notFound = instanceId !== null && settled && info === undefined;
  // A failed repository/versions query cannot prove absence.
  const loadError = instanceId !== null && settled && merged.isError && info === undefined;
  const readyQuery = useModelReady(instanceId, name, version, isLoaded);
  const healthQuery = useModelHealth(instanceId, name, version, isLoaded);
  // null selects every worker of the version.
  const [logWorkerId, setLogWorkerId] = useState<number | null>(null);
  const logsQuery = useWorkerLogs(instanceId, name, version, logWorkerId, 200, isLoaded);
  const summaryQuery = useHealthSummary(instanceId);
  const lastFailure = summaryQuery.data?.models
    .find((m) => m.name === name)
    ?.versions.find((v) => v.version === version)?.last_failure;
  const timelineQuery = useTimeline(instanceId, name, version, 5_000, isLoaded);
  // Editing pauses the config poll so a refresh can't clobber the draft.
  const [configEditing, setConfigEditing] = useState(false);
  const configQuery = useModelConfig(instanceId, name, version, {
    pausePolling: configEditing,
    active: settled && info !== undefined,
  });

  const snapshots = timelineQuery.data ? [timelineQuery.data] : [];
  // Latest timeline point drives the header StatNum row.
  const latestEntry = timelineQuery.data?.entries[timelineQuery.data.entries.length - 1];

  // Hero-layer statement: weight · status · age.
  const statement =
    isLoaded && info
      ? [
          t('versions.ofTraffic', { weight: info.weight }),
          info.status,
          info.loaded_at ? t('versions.loadedSince', { age: formatAge(info.loaded_at) }) : null,
          instanceId,
        ]
          .filter(Boolean)
          .join(' · ')
      : `${name} · ${instanceId}`;

  if (loadError) {
    return (
      <div style={{ display: 'flex', flexDirection: 'column', gap: SPACE[5] }}>
        <PageHeader
          breadcrumb={
            instanceId
              ? [
                  { title: instName ?? instanceId, href: ilink(`/instances/${encodeURIComponent(instanceId)}`) },
                  { title: t('models.title'), href: ilink('/models') },
                  { title: name, href: ilink(`/models/${encodeURIComponent(name)}`) },
                  { title: version },
                ]
              : undefined
          }
          onBack={() => navigate(ilink(`/models/${encodeURIComponent(name)}`))}
          title={version}
        />
        <Card size="small">
          <QueryError error={merged.error} onRetry={merged.refetch} />
        </Card>
      </div>
    );
  }

  if (notFound) {
    return (
      <div style={{ display: 'flex', flexDirection: 'column', gap: SPACE[5] }}>
        <PageHeader
          breadcrumb={
            instanceId
              ? [
                  { title: instName ?? instanceId, href: ilink(`/instances/${encodeURIComponent(instanceId)}`) },
                  { title: t('models.title'), href: ilink('/models') },
                  { title: name, href: ilink(`/models/${encodeURIComponent(name)}`) },
                  { title: version },
                ]
              : undefined
          }
          onBack={() => navigate(ilink(`/models/${encodeURIComponent(name)}`))}
          title={version}
        />
        <Card size="small">
          <Empty description={t('versions.notFound')} />
        </Card>
      </div>
    );
  }

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: SPACE[5] }}>
      <PageHeader
        breadcrumb={
          instanceId
            ? [
                { title: instName ?? instanceId, href: ilink(`/instances/${encodeURIComponent(instanceId)}`) },
                { title: t('models.title'), href: ilink('/models') },
                { title: name, href: ilink(`/models/${encodeURIComponent(name)}`) },
                { title: version },
              ]
            : undefined
        }
        onBack={() => navigate(ilink(`/models/${encodeURIComponent(name)}`))}
        title={
          <span>
            <span style={dataTextStyle}>{version}</span>
            {info?.active && (
              <span style={{ fontSize: TYPE.eyebrow, textTransform: 'uppercase', letterSpacing: '0.06em', color: neutrals.textPrimary, marginLeft: 10 }}>
                ● {t('common.active')}
              </span>
            )}
          </span>
        }
        subtitle={statement}
      />

      {/* Version-layer StatNum row: current QPS/p99/worker
          r/t/RSS/streams from this version's timeline latest point. */}
      {isLoaded && (
        <Reveal order={1}>
          <div style={{ display: 'flex', gap: SPACE[5], flexWrap: 'wrap' }}>
            <StatNum label={t('metrics.qps')} value={latestEntry ? formatNumber(latestEntry.qps) : '-'} />
            <StatNum
              label={t('metrics.p99')}
              value={latestEntry && latestEntry.p99_ms > 0 ? formatMs(latestEntry.p99_ms) : '-'}
            />
            <StatNum label={t('common.workers')} value={info ? `${info.workers.ready}/${info.workers.total}` : '-'} />
            <StatNum
              label={t('metrics.rss')}
              value={latestEntry && latestEntry.rss_mb != null ? Math.round(latestEntry.rss_mb) : '-'}
              unit={latestEntry && latestEntry.rss_mb != null ? 'MB' : undefined}
            />
            <StatNum
              label={t('metrics.activeStreams')}
              value={latestEntry ? formatNumber(latestEntry.active_streams) : '-'}
            />
          </div>
        </Reveal>
      )}

      <Card size="small">
        <Descriptions size="small" column={{ xs: 1, md: 4 }}>
          <Descriptions.Item label={t('common.status')}>
            <StatusBadge
              status={info?.status}
              text={info?.status === 'unloaded' ? t('models.unloaded') : undefined}
            />
          </Descriptions.Item>
          {isLoaded && (
            <>
              <Descriptions.Item label={t('models.ready')}>
                {readyQuery.data ? (readyQuery.data.ready ? t('models.ready') : t('models.notReady')) : '-'}
              </Descriptions.Item>
              <Descriptions.Item label={t('common.weight')}>{info?.weight ?? '-'}</Descriptions.Item>
              <Descriptions.Item label={t('common.loadedAt')}>
                {info?.loaded_at ? t('common.ageAgo', { age: formatAge(info.loaded_at) }) : '-'}
              </Descriptions.Item>
            </>
          )}
          <Descriptions.Item label="">
            {isLoaded ? (
              <Link to={ilink(`/playground?model=${encodeURIComponent(name)}&version=${encodeURIComponent(version)}`)}>
                {t('nav.playground')} →
              </Link>
            ) : can('operator') && info ? (
              <VersionActions model={name} version={info} />
            ) : null}
          </Descriptions.Item>
        </Descriptions>
      </Card>

      <Card size="small" title={t('versions.lastFailure')} loading={summaryQuery.isLoading}>
        {summaryQuery.isError ? (
          <QueryError error={summaryQuery.error} onRetry={() => summaryQuery.refetch()} />
        ) : lastFailure ? (
          <Typography.Text type="danger" style={{ wordBreak: 'break-word' }}>
            {lastFailure}
          </Typography.Text>
        ) : (
          <Typography.Text type="secondary">{t('versions.noLastFailure')}</Typography.Text>
        )}
      </Card>

      {/* Version config view + edit — visible for unloaded versions
          too (review the file before loading). */}
      <Card size="small" title={t('modelConfig.title')} loading={configQuery.isLoading}>
        {configQuery.isError ? (
          configQuery.error instanceof ApiError && configQuery.error.status === 404 ? (
            <Typography.Text type="secondary">{t('modelConfig.unsupported')}</Typography.Text>
          ) : (
            <QueryError error={configQuery.error} onRetry={() => configQuery.refetch()} />
          )
        ) : (
          configQuery.data &&
          instanceId && (
            <ConfigEditor
              instanceId={instanceId}
              model={name}
              version={version}
              data={configQuery.data}
              onEditingChange={setConfigEditing}
            />
          )
        )}
      </Card>

      {isLoaded ? (
        <>
          <Card
            size="small"
            title={`${t('models.healthyWorkers')}: ${healthQuery.data ? `${healthQuery.data.healthy_workers}/${healthQuery.data.total_workers}` : '-'}`}
            loading={healthQuery.isLoading}
          >
            {healthQuery.data && <WorkerMatrix workers={healthQuery.data.workers} />}
          </Card>

          <Card
            size="small"
            title={t('versionLogs.title')}
            loading={logsQuery.isLoading}
            extra={
              <Select
                size="small"
                style={{ minWidth: 160 }}
                value={logWorkerId ?? 'all'}
                onChange={(value) => setLogWorkerId(value === 'all' ? null : Number(value))}
                options={[
                  { value: 'all', label: t('versionLogs.allWorkers') },
                  ...(healthQuery.data?.workers ?? []).map((worker) => ({
                    value: worker.worker_id,
                    label: t('versionLogs.worker', { id: worker.worker_id }),
                  })),
                ]}
              />
            }
          >
            {logsQuery.isError ? (
              <QueryError error={logsQuery.error} onRetry={() => logsQuery.refetch()} />
            ) : logsQuery.data && logsQuery.data.lines.length > 0 ? (
              <div
                style={{
                  display: 'flex',
                  flexDirection: 'column',
                  gap: 2,
                  maxHeight: 320,
                  overflowY: 'auto',
                  fontFamily: 'ui-monospace, SFMono-Regular, Menlo, monospace',
                  fontSize: 12,
                  lineHeight: 1.5,
                }}
              >
                {logsQuery.data.lines.map((line, index) => (
                  <div
                    key={`${line.seq}-${index}`}
                    style={{
                      display: 'flex',
                      gap: 8,
                      whiteSpace: 'pre-wrap',
                      wordBreak: 'break-word',
                      color: logLevelColor(line.level),
                    }}
                  >
                    {line.worker_id !== undefined && (
                      <span style={{ opacity: 0.6, flexShrink: 0 }}>w{line.worker_id}</span>
                    )}
                    <span style={{ opacity: 0.6, flexShrink: 0, width: 48 }}>{line.level}</span>
                    <span>{line.text}</span>
                  </div>
                ))}
              </div>
            ) : (
              <Typography.Text type="secondary">{t('versionLogs.empty')}</Typography.Text>
            )}
          </Card>

          <ChartCard
            title={t('metrics.qps')}
            loading={timelineQuery.isLoading}
            error={timelineQuery.error}
            isEmpty={snapshots.every((s) => s.entries.length === 0)}
            onRetry={() => timelineQuery.refetch()}
          >
            <EChart option={buildTimelineOption(snapshots, 'qps', { palette: chartColors })} group={`ver-${name}-${version}`} />
          </ChartCard>
          <ChartCard
            title={t('metrics.p99')}
            loading={timelineQuery.isLoading}
            error={timelineQuery.error}
            isEmpty={snapshots.every((s) => s.entries.length === 0)}
          >
            <EChart option={buildTimelineOption(snapshots, 'p99_ms', { yAxisName: 'ms', palette: chartColors })} group={`ver-${name}-${version}`} />
          </ChartCard>
        </>
      ) : (
        <Card size="small">
          <Empty description={t('models.loadToView')} />
        </Card>
      )}
    </div>
  );
}
