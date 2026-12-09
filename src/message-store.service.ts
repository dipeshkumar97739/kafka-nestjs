import { Injectable } from '@nestjs/common';
import { EventEmitter } from 'events';

@Injectable()
export class MessageStoreService {
  private messages: any[] = [];
  private ee = new EventEmitter();

  add(message: any) {
    this.messages.push(message);
    this.ee.emit('message', message);
  }

  getAll() {
    return this.messages;
  }

  waitForMessage(timeoutMs = 5000): Promise<any> {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.ee.removeAllListeners('message');
        reject(new Error('timeout waiting for message'));
      }, timeoutMs);

      this.ee.once('message', (m) => {
        clearTimeout(timer);
        resolve(m);
      });
    });
  }
}
