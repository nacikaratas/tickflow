import { ArgumentsHost, Catch, ExceptionFilter, HttpException, Logger } from '@nestjs/common';
import { Response } from 'express';
import { DomainError, DomainErrorCode } from '../../domain/errors';

const STATUS_BY_CODE: Record<DomainErrorCode, number> = {
  VALIDATION: 400,
  NOT_FOUND: 404,
  LIMIT_EXCEEDED: 429,
};

/** Central error handling: one JSON error shape for domain errors, HTTP exceptions and surprises. */
@Catch()
export class AllExceptionsFilter implements ExceptionFilter {
  private readonly logger = new Logger('Errors');

  catch(exception: unknown, host: ArgumentsHost): void {
    const response = host.switchToHttp().getResponse<Response>();
    if (exception instanceof DomainError) {
      response.status(STATUS_BY_CODE[exception.code]).json({
        error: { code: exception.code, message: exception.message, details: exception.details },
      });
      return;
    }
    if (exception instanceof HttpException) {
      const payload = exception.getResponse();
      const object =
        typeof payload === 'string' ? { message: payload } : (payload as Record<string, unknown>);
      response.status(exception.getStatus()).json({
        error: {
          code: (object.code as string) ?? exception.name,
          message: object.message,
          details: object.details,
        },
      });
      return;
    }
    this.logger.error(exception instanceof Error ? exception.stack : exception);
    response.status(500).json({ error: { code: 'INTERNAL', message: 'Internal server error' } });
  }
}
