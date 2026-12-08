import { describe, expect, it, jest } from '@jest/globals';

import { isWakingConnectionError, retryWhileWaking } from './wake-retry';

const refused = () => Object.assign(new Error('connect ECONNREFUSED 10.0.0.1:5432'), { code: 'ECONNREFUSED' });

describe('isWakingConnectionError', () => {
  it('recognises a refused connect, directly and wrapped the way Sequelize and Node report it', () => {
    expect(isWakingConnectionError(refused())).toBe(true);
    expect(isWakingConnectionError({ name: 'SequelizeConnectionRefusedError', parent: refused() })).toBe(true);
    // Dual-stack connect: AggregateError of per-address failures.
    expect(isWakingConnectionError(new AggregateError([refused(), refused()], ''))).toBe(true);
    // Postgres still booting.
    expect(isWakingConnectionError({ code: '57P03' })).toBe(true);
  });

  it('ignores errors a retry cannot fix', () => {
    expect(isWakingConnectionError(Object.assign(new Error('duplicate key'), { code: '23505' }))).toBe(false);
    expect(isWakingConnectionError(new Error('boom'))).toBe(false);
    expect(isWakingConnectionError(undefined)).toBe(false);
  });
});

describe('retryWhileWaking', () => {
  it('retries a refused connection until the dependency is up', async () => {
    const fn = jest
      .fn<() => Promise<string>>()
      .mockRejectedValueOnce(refused())
      .mockRejectedValueOnce(refused())
      .mockResolvedValue('connected');

    await expect(retryWhileWaking({ fn, label: 'test', enabled: true })).resolves.toBe('connected');
    expect(fn).toHaveBeenCalledTimes(3);
  });

  it('does not retry an error unrelated to connecting', async () => {
    const fn = jest.fn<() => Promise<string>>().mockRejectedValue(new Error('syntax error'));

    await expect(retryWhileWaking({ fn, label: 'test', enabled: true })).rejects.toThrow('syntax error');
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it('gives up once the window is used', async () => {
    const fn = jest.fn<() => Promise<string>>().mockRejectedValue(refused());

    await expect(retryWhileWaking({ fn, label: 'test', enabled: true, windowMs: 600 })).rejects.toThrow('ECONNREFUSED');
    expect(fn.mock.calls.length).toBeGreaterThan(1);
  });

  it('calls once and passes the failure through when idle sleep is off', async () => {
    const fn = jest.fn<() => Promise<string>>().mockRejectedValue(refused());

    await expect(retryWhileWaking({ fn, label: 'test', enabled: false })).rejects.toThrow('ECONNREFUSED');
    expect(fn).toHaveBeenCalledTimes(1);
  });
});
