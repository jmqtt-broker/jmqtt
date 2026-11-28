import SparkMD5 from 'spark-md5';

const API_BASE = '/jmqtt-api';

function md5(str: string): string {
  return SparkMD5.hash(str);
}

async function request<T>(path: string, options: RequestInit = {}): Promise<T> {
  const res = await fetch(API_BASE + path, {
    ...options,
    credentials: 'include',
    headers: {
      'Content-Type': 'application/json',
      ...(options.headers || {})
    }
  });

  const text = await res.text();

  if (!res.ok) {
    let message = `请求失败 (${res.status})`;
    try {
      const err = JSON.parse(text);
      if (err.detail) message = err.detail;
      else if (err.message) message = err.message;
    } catch {
      if (text) message = text;
    }
    throw new Error(message);
  }

  if (!text) return undefined as T;
  return JSON.parse(text) as T;
}

export interface UserInfo {
  username: string;
  nickname: string;
  token: string;
}

export async function login(username: string, password: string): Promise<UserInfo> {
  return request<UserInfo>('/login', {
    method: 'POST',
    body: JSON.stringify({ username, password: md5(password) })
  });
}

export async function getMe(): Promise<UserInfo> {
  return request<UserInfo>('/me');
}

export async function logout(): Promise<void> {
  await request<string>('/logout', { method: 'POST' });
}
