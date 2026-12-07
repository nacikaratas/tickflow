export type SendDecision = 'send' | 'skip' | 'close';

/**
 * Per-client flow control from the socket's queued bytes. Live market data is "latest wins":
 * a slow reader skips frames (the next one carries the newer state anyway) and a reader that
 * falls hopelessly behind is disconnected instead of letting server memory grow.
 */
export function decideSend(
  bufferedBytes: number,
  skipAbove: number,
  closeAbove: number,
): SendDecision {
  if (bufferedBytes > closeAbove) return 'close';
  if (bufferedBytes > skipAbove) return 'skip';
  return 'send';
}
