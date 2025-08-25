#!/usr/bin/env python3
"""
Radfi Token Monitor - Скрипт мониторинга новых токенов через официальный API
Отправляет уведомления о новых торговых парах в Discord канал
Исправленная версия для Windows с поддержкой кириллицы и эмодзи
"""

import asyncio
import json
import logging
import time
import sys
from datetime import datetime
from typing import Dict, List, Optional, Set
import aiohttp
import sqlite3
from dataclasses import dataclass, asdict
import os

# Исправление кодировки для Windows
if sys.platform.startswith('win'):
    import locale
    # Устанавливаем UTF-8 для стандартного вывода
    sys.stdout.reconfigure(encoding='utf-8', errors='ignore')
    sys.stderr.reconfigure(encoding='utf-8', errors='ignore')

# Настройка логирования с поддержкой UTF-8
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('radfi_monitor.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# Устанавливаем кодировку для логгера
for handler in logger.handlers:
    if hasattr(handler, 'setEncoding'):
        handler.setEncoding('utf-8')

@dataclass
class TokenInfo:
    """Информация о токене"""
    token_id: str
    display_ticker: str
    rune_name: str
    spaced_rune: str
    symbol: str
    decimals: int
    supply: str
    premine: str
    price: float
    price_in_sats: float
    volume_24h: float
    volume_24h_in_sats: float
    market_cap: float
    market_cap_in_sats: float
    token_address: str
    created_at: int
    first_seen: int

class TokenDatabase:
    """Управление базой данных токенов"""
    
    def __init__(self, db_path: str = "radfi_tokens.db"):
        self.db_path = db_path
        self.init_database()
    
    def init_database(self):
        """Инициализация базы данных"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS tokens (
                token_id TEXT PRIMARY KEY,
                display_ticker TEXT,
                rune_name TEXT,
                spaced_rune TEXT,
                symbol TEXT,
                decimals INTEGER,
                supply TEXT,
                premine TEXT,
                price REAL,
                price_in_sats REAL,
                volume_24h REAL,
                volume_24h_in_sats REAL,
                market_cap REAL,
                market_cap_in_sats REAL,
                token_address TEXT,
                created_at INTEGER,
                first_seen INTEGER,
                notified BOOLEAN DEFAULT FALSE
            )
        ''')
        
        conn.commit()
        conn.close()
    
    def add_token(self, token: TokenInfo) -> bool:
        """Добавить токен в базу данных"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            cursor.execute('''
                INSERT OR IGNORE INTO tokens 
                (token_id, display_ticker, rune_name, spaced_rune, symbol, decimals,
                 supply, premine, price, price_in_sats, volume_24h, volume_24h_in_sats,
                 market_cap, market_cap_in_sats, token_address, created_at, first_seen)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                token.token_id, token.display_ticker, token.rune_name, token.spaced_rune,
                token.symbol, token.decimals, token.supply, token.premine,
                token.price, token.price_in_sats, token.volume_24h, token.volume_24h_in_sats,
                token.market_cap, token.market_cap_in_sats, token.token_address,
                token.created_at, token.first_seen
            ))
            
            result = cursor.rowcount > 0
            conn.commit()
            conn.close()
            return result
            
        except Exception as e:
            logger.error(f"Ошибка при добавлении токена в БД: {e}")
            return False
    
    def get_unnotified_tokens(self) -> List[TokenInfo]:
        """Получить токены, о которых еще не отправлены уведомления"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            cursor.execute('''
                SELECT * FROM tokens WHERE notified = FALSE 
                ORDER BY created_at DESC, first_seen DESC
            ''')
            
            tokens = []
            for row in cursor.fetchall():
                token = TokenInfo(
                    token_id=row[0], display_ticker=row[1], rune_name=row[2], spaced_rune=row[3],
                    symbol=row[4], decimals=row[5], supply=row[6], premine=row[7],
                    price=row[8], price_in_sats=row[9], volume_24h=row[10], volume_24h_in_sats=row[11],
                    market_cap=row[12], market_cap_in_sats=row[13], token_address=row[14],
                    created_at=row[15], first_seen=row[16]
                )
                tokens.append(token)
            
            conn.close()
            return tokens
            
        except Exception as e:
            logger.error(f"Ошибка при получении токенов из БД: {e}")
            return []
    
    def mark_notified(self, token_id: str):
        """Отметить токен как уведомленный"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            cursor.execute('''
                UPDATE tokens SET notified = TRUE WHERE token_id = ?
            ''', (token_id,))
            
            conn.commit()
            conn.close()
            
        except Exception as e:
            logger.error(f"Ошибка при обновлении статуса токена: {e}")
    
    def get_all_token_ids(self) -> Set[str]:
        """Получить все известные ID токенов"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            cursor.execute('SELECT token_id FROM tokens')
            token_ids = {row[0] for row in cursor.fetchall()}
            
            conn.close()
            return token_ids
            
        except Exception as e:
            logger.error(f"Ошибка при получении ID токенов: {e}")
            return set()

class RadfiTokenMonitor:
    """Основной класс мониторинга токенов"""
    
    def __init__(self, discord_webhook_url: str, check_interval: int = 60):
        self.webhook_url = discord_webhook_url
        self.check_interval = check_interval
        self.db = TokenDatabase()
        self.session: Optional[aiohttp.ClientSession] = None
        
        # Флаг первого запуска для проверки работоспособности
        self.is_first_run = True
        
        # Основной API endpoint
        self.api_url = "https://api.radfi.org/api/tokens"
        self.api_params = {
            'isTest_eq': 'false',
            'displayTicker_regex': '/.*/i', 
            'volume24h_gte': '0',
            'page': '1',
            'pageSize': '50',  # Увеличиваем для лучшего покрытия
            'sort': '-createdAt'  # Сортируем по времени создания
        }
        
        # Заголовки для запросов
        self.headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'Accept': 'application/json',
            'Accept-Language': 'en-US,en;q=0.9',
            'Referer': 'https://app.radfi.co/',
            'Origin': 'https://app.radfi.co'
        }
    
    async def start(self):
        """Запуск мониторинга"""
        logger.info("Запуск Radfi Token Monitor")
        
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=30),
            headers=self.headers
        )
        
        # Проверка работоспособности при первом запуске
        await self.run_initial_check()
        
        # Запускаем периодическую проверку
        self.monitor_task = asyncio.create_task(self.monitor_loop())
        
        try:
            await self.monitor_task
        except KeyboardInterrupt:
            logger.info("Получен сигнал остановки")
        finally:
            await self.stop()
    
    async def stop(self):
        """Остановка мониторинга"""
        logger.info("Остановка мониторинга")
        
        if hasattr(self, 'monitor_task'):
            self.monitor_task.cancel()
        
        if self.session:
            await self.session.close()
    
    async def monitor_loop(self):
        """Основной цикл мониторинга"""
        while True:
            try:
                if not self.is_first_run:
                    await self.check_for_new_tokens()
                    await self.send_notifications()
                
                await asyncio.sleep(self.check_interval)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Ошибка в цикле мониторинга: {e}")
                await asyncio.sleep(60)  # Пауза при ошибке
    
    async def run_initial_check(self):
        """Проверка работоспособности при первом запуске"""
        logger.info("Выполняю проверку работоспособности...")
        
        try:
            # Отправляем тестовое сообщение в Discord
            await self.send_startup_message()
            
            # Получаем текущие токены
            current_tokens = await self.fetch_tokens_from_api()
            
            if current_tokens:
                logger.info(f"Найдено {len(current_tokens)} текущих токенов")
                
                # Показываем последний токен как пример
                if current_tokens:
                    example_token = current_tokens[0]  # Первый токен (самый новый)
                    await self.send_test_token_notification(example_token)
                    
                    # Сохраняем все найденные токены как уже известные
                    for token in current_tokens:
                        self.db.add_token(token)
                        self.db.mark_notified(token.token_id)
            else:
                logger.warning("Не удалось получить токены для проверки работоспособности")
                await self.send_error_message("Не удалось получить данные из API")
            
            logger.info("Проверка работоспособности завершена, начинаю мониторинг новых токенов...")
            self.is_first_run = False
            
        except Exception as e:
            logger.error(f"Ошибка при проверке работоспособности: {e}")
            await self.send_error_message(f"Ошибка при проверке: {str(e)}")
    
    async def fetch_tokens_from_api(self) -> List[TokenInfo]:
        """Получение токенов из API"""
        try:
            async with self.session.get(self.api_url, params=self.api_params) as response:
                if response.status == 200:
                    data = await response.json()
                    
                    if data.get('code') == '1' and 'data' in data:
                        tokens = []
                        for token_data in data['data']:
                            token = self.parse_token_data(token_data)
                            if token:
                                tokens.append(token)
                        
                        logger.debug(f"Получено {len(tokens)} токенов из API")
                        return tokens
                    else:
                        logger.warning(f"API вернул неожиданный формат: {data}")
                        return []
                else:
                    logger.error(f"API вернул статус {response.status}")
                    return []
        
        except Exception as e:
            logger.error(f"Ошибка при запросе к API: {e}")
            return []
    
    def parse_token_data(self, token_data: Dict) -> Optional[TokenInfo]:
        """Парсинг данных токена из API"""
        try:
            return TokenInfo(
                token_id=token_data.get('tokenId', ''),
                display_ticker=token_data.get('displayTicker', ''),
                rune_name=token_data.get('rune', ''),
                spaced_rune=token_data.get('spacedRune', ''),
                symbol=token_data.get('symbol', ''),
                decimals=token_data.get('decimals', 0),
                supply=token_data.get('supply', '0'),
                premine=token_data.get('premine', '0'),
                price=float(token_data.get('price', 0)),
                price_in_sats=float(token_data.get('priceInSats', 0)),
                volume_24h=float(token_data.get('volume24h', 0)),
                volume_24h_in_sats=float(token_data.get('volume24hInSats', 0)),
                market_cap=float(token_data.get('marketCap', 0)),
                market_cap_in_sats=float(token_data.get('marketCapInSats', 0)),
                token_address=token_data.get('tokenAddress', ''),
                created_at=int(token_data.get('createdAt', int(time.time() * 1000))),
                first_seen=int(time.time())
            )
            
        except Exception as e:
            logger.warning(f"Ошибка при парсинге токена: {e}")
            return None
    
    async def check_for_new_tokens(self):
        """Проверка новых токенов"""
        logger.debug("Проверка новых токенов...")
        
        # Получаем известные токены
        known_token_ids = self.db.get_all_token_ids()
        
        # Получаем текущие токены из API
        current_tokens = await self.fetch_tokens_from_api()
        
        new_tokens_count = 0
        for token in current_tokens:
            if token.token_id not in known_token_ids:
                if self.db.add_token(token):
                    new_tokens_count += 1
                    logger.info(f"Новый токен: {token.spaced_rune} ({token.display_ticker})")
        
        if new_tokens_count > 0:
            logger.info(f"Найдено {new_tokens_count} новых токенов")
    
    async def send_notifications(self):
        """Отправка уведомлений в Discord"""
        unnotified_tokens = self.db.get_unnotified_tokens()
        
        if not unnotified_tokens:
            return
        
        logger.info(f"Отправка уведомлений о {len(unnotified_tokens)} токенах")
        
        for token in unnotified_tokens:
            try:
                await self.send_token_notification(token)
                self.db.mark_notified(token.token_id)
                
                # Небольшая задержка между сообщениями
                await asyncio.sleep(2)
                
            except Exception as e:
                logger.error(f"Ошибка при отправке уведомления о токене {token.spaced_rune}: {e}")
    
    async def send_startup_message(self):
        """Отправка сообщения о запуске"""
        embed_data = {
            "title": "🚀 Radfi Token Monitor запущен!",
            "description": f"Мониторинг новых Bitcoin Runes токенов через [официальный API](https://api.radfi.org) активен",
            "color": 0x00ff88,
            "timestamp": datetime.now().isoformat(),
            "fields": [
                {
                    "name": "⏱️ Интервал проверки",
                    "value": f"{self.check_interval} секунд",
                    "inline": True
                },
                {
                    "name": "📊 Размер страницы",
                    "value": f"{self.api_params['pageSize']} токенов",
                    "inline": True
                },
                {
                    "name": "🔗 Источник",
                    "value": "[radfi.co](https://app.radfi.co/pool?tab=tokens)",
                    "inline": True
                }
            ],
            "footer": {
                "text": "Проверка работоспособности..."
            }
        }
        
        webhook_data = {"embeds": [embed_data]}
        
        async with self.session.post(self.webhook_url, json=webhook_data) as response:
            if response.status == 204:
                logger.info("Сообщение о запуске отправлено")
            else:
                error_text = await response.text()
                logger.error(f"Ошибка при отправке сообщения о запуске: {response.status} - {error_text}")
    
    async def send_test_token_notification(self, token: TokenInfo):
        """Отправка тестового уведомления о токене"""
        embed_data = {
            "title": f"🧪 Тест: Текущий лучший токен",
            "description": f"**{token.spaced_rune}** {token.symbol}\n\n*{token.display_ticker}*\n\nЭто пример текущего токена в системе. Далее будут показываться только новые токены.",
            "color": 0xffa500,  # Оранжевый цвет
            "timestamp": datetime.fromtimestamp(token.created_at / 1000).isoformat(),
            "fields": [
                {
                    "name": "🆔 Token ID",
                    "value": f"`{token.token_id}`",
                    "inline": True
                },
                {
                    "name": "🎯 Тикер",
                    "value": token.display_ticker,
                    "inline": True
                },
                {
                    "name": "🔢 Точность",
                    "value": str(token.decimals),
                    "inline": True
                },
                {
                    "name": "💰 Цена",
                    "value": f"${token.price:.8f}",
                    "inline": True
                },
                {
                    "name": "⚡ Цена в сатоши",
                    "value": f"{token.price_in_sats:.2f} sats",
                    "inline": True
                },
                {
                    "name": "📊 Объем 24ч",
                    "value": f"${token.volume_24h:,.0f}" if token.volume_24h > 0 else "N/A",
                    "inline": True
                }
            ],
            "footer": {
                "text": "Проверка работоспособности • Далее только новые токены"
            }
        }
        
        # Добавляем рыночную капитализацию
        if token.market_cap > 0:
            embed_data["fields"].append({
                "name": "📈 Рын. капитализация",
                "value": f"${token.market_cap:,.0f}",
                "inline": True
            })
        
        # Добавляем ссылки
        links = [
            f"[🔗 Торговать](https://app.radfi.co/rune/{token.token_id})",
            f"[📊 Пулы](https://app.radfi.co/pool?tab=tokens)"
        ]
        
        embed_data["description"] += f"\n\n{' • '.join(links)}"
        
        webhook_data = {"embeds": [embed_data]}
        
        async with self.session.post(self.webhook_url, json=webhook_data) as response:
            if response.status == 204:
                logger.info(f"Тестовое уведомление о токене {token.spaced_rune} отправлено")
            else:
                error_text = await response.text()
                logger.error(f"Ошибка при отправке тестового уведомления: {response.status} - {error_text}")
    
    async def send_token_notification(self, token: TokenInfo):
        """Отправка уведомления о новом токене"""
        embed_data = {
            "title": f"🆕 Новый токен: {token.spaced_rune}",
            "description": f"**{token.symbol}** *{token.display_ticker}*",
            "color": 0x00ff88,  # Зеленый цвет
            "timestamp": datetime.fromtimestamp(token.created_at / 1000).isoformat(),
            "fields": [
                {
                    "name": "🆔 Token ID",
                    "value": f"`{token.token_id}`",
                    "inline": True
                },
                {
                    "name": "🎯 Тикер",
                    "value": token.display_ticker,
                    "inline": True
                },
                {
                    "name": "🔢 Точность",
                    "value": str(token.decimals),
                    "inline": True
                },
                {
                    "name": "💰 Цена",
                    "value": f"${token.price:.8f}",
                    "inline": True
                },
                {
                    "name": "⚡ Цена в сатоши",
                    "value": f"{token.price_in_sats:.2f} sats",
                    "inline": True
                }
            ],
            "footer": {
                "text": "Новый токен на Radfi"
            }
        }
        
        # Добавляем объем торгов если есть
        if token.volume_24h > 0:
            embed_data["fields"].append({
                "name": "📊 Объем 24ч",
                "value": f"${token.volume_24h:,.0f}",
                "inline": True
            })
        
        # Добавляем рыночную капитализацию
        if token.market_cap > 0:
            embed_data["fields"].append({
                "name": "📈 Рын. капитализация", 
                "value": f"${token.market_cap:,.0f}",
                "inline": True
            })
        
        # Добавляем информацию о выпуске
        if token.supply and token.supply != '0':
            supply_formatted = f"{int(token.supply):,}" if token.supply.isdigit() else token.supply
            embed_data["fields"].append({
                "name": "💎 Общий выпуск",
                "value": supply_formatted,
                "inline": True
            })
        
        # Добавляем премайн если есть
        if token.premine and token.premine != '0':
            premine_formatted = f"{int(token.premine):,}" if token.premine.isdigit() else token.premine
            embed_data["fields"].append({
                "name": "⚡ Премайн",
                "value": premine_formatted,
                "inline": True
            })
        
        # Добавляем ссылки
        links = [
            f"[🔗 Торговать](https://app.radfi.co/rune/{token.token_id})",
            f"[📊 Пулы](https://app.radfi.co/pool?tab=tokens)"
        ]
        
        if token.token_address:
            links.append(f"[📋 Контракт]({token.token_address})")
        
        embed_data["description"] += f"\n\n{' • '.join(links)}"
        
        webhook_data = {"embeds": [embed_data]}
        
        async with self.session.post(self.webhook_url, json=webhook_data) as response:
            if response.status == 204:
                logger.info(f"Уведомление о токене {token.spaced_rune} отправлено")
            else:
                error_text = await response.text()
                logger.error(f"Ошибка при отправке уведомления: {response.status} - {error_text}")
    
    async def send_error_message(self, error_text: str):
        """Отправка сообщения об ошибке"""
        embed_data = {
            "title": "❌ Ошибка при проверке работоспособности",
            "description": error_text,
            "color": 0xff0000,  # Красный цвет
            "timestamp": datetime.now().isoformat(),
            "footer": {
                "text": "Radfi Token Monitor"
            }
        }
        
        webhook_data = {"embeds": [embed_data]}
        
        try:
            async with self.session.post(self.webhook_url, json=webhook_data) as response:
                if response.status == 204:
                    logger.info("Сообщение об ошибке отправлено")
        except Exception as e:
            logger.error(f"Не удалось отправить сообщение об ошибке: {e}")

def main():
    """Основная функция"""
    # Ваш Discord Webhook URL
    discord_webhook = "https://discord.com/api/webhooks/1409561583847477320/iUR8_kq8Cw87_Fgw-HZeMV25ABqeFsLcv_Gq6wjIPMa4A1i8nI9Lcohqxwj9b_1wdqch"
    
    # Можно также получать из переменных окружения (опционально)
    discord_webhook = os.getenv('DISCORD_WEBHOOK_URL', discord_webhook)
    check_interval = int(os.getenv('CHECK_INTERVAL', '60'))
    
    if not discord_webhook:
        print("Ошибка: Webhook не настроен!")
        print("Создайте новый webhook в Discord:")
        print("1. Настройки канала -> Интеграции -> Webhooks -> Создать Webhook")
        print("2. Скопируйте URL и замените в коде")
        return
    
    print(f"Мониторинг API: https://api.radfi.org/api/tokens")
    print(f"Интервал проверки: {check_interval} секунд")
    print(f"Сортировка: по времени создания (новые первые)")
    
    # Создаем и запускаем монитор
    monitor = RadfiTokenMonitor(discord_webhook, check_interval)
    
    try:
        asyncio.run(monitor.start())
    except KeyboardInterrupt:
        logger.info("Мониторинг остановлен пользователем")
    except Exception as e:
        logger.error(f"Критическая ошибка: {e}")

if __name__ == "__main__":
    main()