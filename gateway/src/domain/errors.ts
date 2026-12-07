export type DomainErrorCode = 'VALIDATION' | 'NOT_FOUND' | 'LIMIT_EXCEEDED';

/** Base class for every business-rule violation. The HTTP layer maps `code` to a status. */
export class DomainError extends Error {
  constructor(
    readonly code: DomainErrorCode,
    message: string,
    readonly details?: Record<string, unknown>,
  ) {
    super(message);
    this.name = 'DomainError';
  }
}

export class UnknownSymbolError extends DomainError {
  constructor(symbol: string) {
    super('NOT_FOUND', `Unknown symbol ${symbol}`, { symbol });
  }
}

export class SubscriptionLimitError extends DomainError {
  constructor(limit: number) {
    super('LIMIT_EXCEEDED', `A client may hold at most ${limit} subscriptions`, { limit });
  }
}
