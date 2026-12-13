import { Alert, Button } from 'antd';
import { useTranslation } from 'react-i18next';

interface QueryErrorProps {
  error: Error | null | undefined;
  onRetry?: () => void;
}

/** Failure panel for a settled query. Callers render this instead of an empty
 * or not-found state so a failed request never reads as "nothing here". */
export function QueryError({ error, onRetry }: QueryErrorProps) {
  const { t } = useTranslation();
  return (
    <Alert
      type="error"
      showIcon
      message={t('common.loadError')}
      description={error?.message}
      action={
        onRetry ? (
          <Button size="small" onClick={onRetry}>
            {t('common.retry')}
          </Button>
        ) : undefined
      }
    />
  );
}
