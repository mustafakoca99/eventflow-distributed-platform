import * as signalR from '@microsoft/signalr';
import type { RealtimeNotification } from '../types/eventflow';

const HUB_URL = ((import.meta.env.VITE_API_BASE_URL as string | undefined) ?? '') + '/hubs/events';

export function createEventStreamConnection(
  onUpdate: (notification: RealtimeNotification) => void,
  onStateChange: (state: 'connected' | 'reconnecting' | 'disconnected') => void
) {
  const connection = new signalR.HubConnectionBuilder()
    .withUrl(HUB_URL)
    .withAutomaticReconnect([0, 2000, 5000, 10000])
    .configureLogging(signalR.LogLevel.Warning)
    .build();

  connection.on('EventUpdated', (payload: RealtimeNotification) => {
    onUpdate(payload);
  });

  connection.onreconnecting(() => onStateChange('reconnecting'));
  connection.onreconnected(() => onStateChange('connected'));
  connection.onclose(() => onStateChange('disconnected'));

  return connection;
}
