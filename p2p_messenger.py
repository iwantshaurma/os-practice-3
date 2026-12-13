#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import socket
import struct
import threading
import json
import logging
import signal
import sys
import os
import time
import uuid
from datetime import datetime

# ============================================================
# 1. КОНФИГУРАЦИЯ И ЛОГИРОВАНИЕ
# ============================================================

CONFIG_FILE = "config.json"
LOG_FILE = "messenger.log"

DEFAULT_CONFIG = {
    "tcp_host": "0.0.0.0",
    "tcp_port": 0,
    "udp_discovery_port": 50000,
    "broadcast_interval": 5.0
}


def load_config():
    """Загружает конфиг из файла. Если файла нет — создаёт его."""
    if not os.path.exists(CONFIG_FILE):
        with open(CONFIG_FILE, "w", encoding="utf-8") as f:
            json.dump(DEFAULT_CONFIG, f, indent=4, ensure_ascii=False)
        logging.info("Создан файл конфигурации по умолчанию: %s", CONFIG_FILE)
        return DEFAULT_CONFIG.copy()

    with open(CONFIG_FILE, "r", encoding="utf-8") as f:
        cfg = json.load(f)

    # Дополняем недостающие ключи значениями по умолчанию
    for key, value in DEFAULT_CONFIG.items():
        cfg.setdefault(key, value)

    return cfg


def setup_logging():
    """Логирование и в файл, и в консоль. Ошибки — обязательно."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(threadName)s: %(message)s",
        handlers=[
            logging.FileHandler(LOG_FILE, encoding="utf-8"),
            logging.StreamHandler(sys.stdout)
        ]
    )


# ============================================================
# 2. ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ ДЛЯ ПРОТОКОЛА
# ============================================================

def send_json_message(sock: socket.socket, obj: dict):
    """
    Отправляет JSON-объект по TCP.
    Формат: 4 байта длины (сетевой порядок) + тело JSON в UTF-8.
    Это защищает от «склейки» сообщений.
    """
    data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
    length = struct.pack("!I", len(data))
    sock.sendall(length + data)


def recv_json_message(sock: socket.socket) -> dict | None:
    """
    Принимает ровно одно JSON-сообщение по TCP.
    Возвращает dict или None, если соединение закрыто.
    """
    raw_len = recv_exact(sock, 4)
    if raw_len is None:
        return None
    (length,) = struct.unpack("!I", raw_len)
    if length == 0:
        return None
    body = recv_exact(sock, length)
    if body is None:
        return None
    return json.loads(body.decode("utf-8"))


def recv_exact(sock: socket.socket, n: int) -> bytes | None:
    """Читает ровно n байт. Возвращает None, если соединение закрылось."""
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            return None
        buf += chunk
    return buf


def now_str() -> str:
    """Дата и время с точностью до секунды."""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


# ============================================================
# 3. ОСНОВНОЙ КЛАСС УЗЛА
# ============================================================

class P2PMessenger:
    def __init__(self):
        self.config = load_config()
        self.node_id = str(uuid.uuid4())[:8]
        self.node_name = f"Node-{self.node_id}"

        # Сокеты
        self.tcp_server_socket: socket.socket | None = None
        self.udp_discovery_socket: socket.socket | None = None
        self.udp_broadcast_socket: socket.socket | None = None

        # Фактический TCP-порт, который слушаем (может быть выбран автоматически)
        self.tcp_port: int | None = None

        # Общие данные, защищённые блокировками
        self.peers: dict[str, dict] = {}          # peer_id -> {"ip": ..., "tcp_port": ..., "last_seen": ...}
        self.peers_lock = threading.Lock()

        self.messages: list[dict] = []             # история сообщений
        self.messages_lock = threading.Lock()

        # Управление завершением
        self.shutdown_event = threading.Event()
        self.threads: list[threading.Thread] = []

    # --------------------------------------------------------
    # 3.1. Запуск
    # --------------------------------------------------------
    def start(self):
        self._create_tcp_server()
        self._create_udp_discovery()

        # Поток TCP-сервера
        t_tcp = threading.Thread(target=self._tcp_server_loop, name="TCP-Server", daemon=False)
        t_tcp.start()
        self.threads.append(t_tcp)

        # Поток UDP-обнаружения (приём)
        t_udp = threading.Thread(target=self._udp_discovery_loop, name="UDP-Discovery", daemon=False)
        t_udp.start()
        self.threads.append(t_udp)

        # Поток периодического broadcast
        t_bcast = threading.Thread(target=self._broadcast_loop, name="UDP-Broadcast", daemon=False)
        t_bcast.start()
        self.threads.append(t_bcast)

        logging.info("Узел %s запущен. TCP-порт: %s, UDP-обнаружение: %s",
                     self.node_name, self.tcp_port, self.config["udp_discovery_port"])

    def _create_tcp_server(self):
        """Создаёт TCP-сервер. Порт 0 = автоматический выбор."""
        self.tcp_server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp_server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        # Таймаут нужен, чтобы accept() периодически просыпался и проверял shutdown_event
        self.tcp_server_socket.settimeout(1.0)

        host = self.config["tcp_host"]
        port = int(self.config["tcp_port"])
        self.tcp_server_socket.bind((host, port))
        self.tcp_server_socket.listen(50)
        self.tcp_port = self.tcp_server_socket.getsockname()[1]

    def _create_udp_discovery(self):
        """Создаёт UDP-сокет для приёма broadcast и отдельный — для отправки."""
        # Приёмный сокет
        self.udp_discovery_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp_discovery_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        # Позволяет нескольким экземплярам на одной машине слушать один UDP-порт (Linux)
        if hasattr(socket, "SO_REUSEPORT"):
            try:
                self.udp_discovery_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except OSError:
                pass
        self.udp_discovery_socket.settimeout(1.0)
        self.udp_discovery_socket.bind(("", int(self.config["udp_discovery_port"])))

        # Отправочный сокет (broadcast)
        self.udp_broadcast_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp_broadcast_socket.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)

    # --------------------------------------------------------
    # 3.2. TCP-сервер: приём сообщений
    # --------------------------------------------------------
    def _tcp_server_loop(self):
        logging.info("TCP-сервер слушает порт %s", self.tcp_port)
        while not self.shutdown_event.is_set():
            try:
                conn, addr = self.tcp_server_socket.accept()
            except socket.timeout:
                continue
            except OSError:
                break

            # Каждое входящее соединение обрабатываем в отдельном потоке
            t = threading.Thread(
                target=self._handle_tcp_client,
                args=(conn, addr),
                name=f"TCP-Client-{addr[0]}:{addr[1]}",
                daemon=False
            )
            t.start()
            self.threads.append(t)

        logging.info("TCP-сервер остановлен.")

    def _handle_tcp_client(self, conn: socket.socket, addr):
        try:
            conn.settimeout(5.0)
            obj = recv_json_message(conn)
            if obj is None:
                return

            if obj.get("type") == "message":
                self._on_incoming_message(obj, addr)
            else:
                logging.warning("Неизвестный тип сообщения от %s: %s", addr, obj.get("type"))

        except Exception as e:
            logging.error("Ошибка при обработке TCP-клиента %s: %s", addr, e, exc_info=True)
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _on_incoming_message(self, obj: dict, addr):
        """Вызывается, когда пришло сообщение по TCP."""
        text = obj.get("text", "")
        sender = obj.get("sender_name", "Unknown")
        ts = obj.get("timestamp", now_str())

        record = {
            "direction": "IN",
            "sender": sender,
            "text": text,
            "timestamp": ts,
            "from_addr": f"{addr[0]}:{addr[1]}"
        }
        with self.messages_lock:
            self.messages.append(record)

        # Вывод в консоль
        print(f"\n[ВХОДЯЩЕЕ] {ts} | {sender} ({addr[0]}:{addr[1]})")
        print(f"  {text}")
        print("> ", end="", flush=True)

        # Обновляем информацию о пире (если его ещё нет — добавляем)
        peer_id = obj.get("sender_id")
        if peer_id:
            self._update_peer(peer_id, addr[0], obj.get("sender_tcp_port"), sender_name=sender)

    # --------------------------------------------------------
    # 3.3. UDP-обнаружение: приём broadcast
    # --------------------------------------------------------
    def _udp_discovery_loop(self):
        port = self.config["udp_discovery_port"]
        logging.info("UDP-обнаружение слушает порт %s", port)

        while not self.shutdown_event.is_set():
            try:
                data, addr = self.udp_discovery_socket.recvfrom(4096)
            except socket.timeout:
                continue
            except OSError:
                break

            try:
                obj = json.loads(data.decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError):
                logging.warning("Получен некорректный UDP-пакет от %s", addr)
                continue

            if obj.get("type") != "DISCOVER":
                continue

            peer_id = obj.get("id")
            if not peer_id or peer_id == self.node_id:
                continue  # игнорируем себя

            tcp_port = obj.get("tcp_port")
            name = obj.get("name", f"Peer-{peer_id}")
            if tcp_port:
                self._update_peer(peer_id, addr[0], int(tcp_port), sender_name=name)

        logging.info("UDP-обнаружение остановлено.")

    # --------------------------------------------------------
    # 3.4. UDP-обнаружение: периодическая отправка broadcast
    # --------------------------------------------------------
    def _broadcast_loop(self):
        interval = float(self.config["broadcast_interval"])
        port = int(self.config["udp_discovery_port"])
        payload = {
            "type": "DISCOVER",
            "id": self.node_id,
            "name": self.node_name,
            "tcp_port": self.tcp_port
        }
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")

        while not self.shutdown_event.is_set():
            try:
                self.udp_broadcast_socket.sendto(data, ("255.255.255.255", port))
                logging.debug("Отправлен broadcast: %s", payload)
            except OSError as e:
                logging.error("Ошибка отправки broadcast: %s", e)

            # Ждём interval секунд, но просыпаемся при shutdown
            self.shutdown_event.wait(interval)

        logging.info("Broadcast-поток остановлен.")

    # --------------------------------------------------------
    # 3.5. Работа со списком пиров (потокобезопасно)
    # --------------------------------------------------------
    def _update_peer(self, peer_id: str, ip: str, tcp_port: int | None, sender_name: str = ""):
        if not tcp_port:
            return
        with self.peers_lock:
            existing = self.peers.get(peer_id)
            if existing is None:
                self.peers[peer_id] = {
                    "ip": ip,
                    "tcp_port": int(tcp_port),
                    "last_seen": time.time(),
                    "name": sender_name or f"Peer-{peer_id}"
                }
                logging.info("Обнаружен новый пир: %s (%s:%s)", self.peers[peer_id]["name"], ip, tcp_port)
                print(f"\n[ОБНАРУЖЕН] {self.peers[peer_id]['name']} — {ip}:{tcp_port}")
                print("> ", end="", flush=True)
            else:
                existing["ip"] = ip
                existing["tcp_port"] = int(tcp_port)
                existing["last_seen"] = time.time()
                if sender_name:
                    existing["name"] = sender_name

    def _get_peers_snapshot(self) -> list[dict]:
        with self.peers_lock:
            return [dict(p) for p in self.peers.values()]

    # --------------------------------------------------------
    # 3.6. Отправка сообщения пиру
    # --------------------------------------------------------
    def send_message_to_peer(self, peer: dict, text: str) -> bool:
        ip = peer["ip"]
        port = peer["tcp_port"]
        obj = {
            "type": "message",
            "sender_id": self.node_id,
            "sender_name": self.node_name,
            "sender_tcp_port": self.tcp_port,
            "text": text,
            "timestamp": now_str()
        }
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(5.0)
                s.connect((ip, port))
                send_json_message(s, obj)
            logging.info("Сообщение отправлено %s (%s:%s)", peer.get("name"), ip, port)

            record = {
                "direction": "OUT",
                "sender": self.node_name,
                "text": text,
                "timestamp": obj["timestamp"],
                "to_addr": f"{ip}:{port}"
            }
            with self.messages_lock:
                self.messages.append(record)

            print(f"\n[ОТПРАВЛЕНО] {obj['timestamp']} | -> {peer.get('name')} ({ip}:{port})")
            print(f"  {text}")
            print("> ", end="", flush=True)
            return True
        except Exception as e:
            logging.error("Не удалось отправить сообщение %s:%s — %s", ip, port, e, exc_info=True)
            print(f"\n[ОШИБКА] Не удалось отправить {peer.get('name')}: {e}")
            print("> ", end="", flush=True)
            return False

    # --------------------------------------------------------
    # 3.7. Корректное завершение
    # --------------------------------------------------------
    def shutdown(self):
        if self.shutdown_event.is_set():
            return
        logging.info("Начинаю корректное завершение...")
        self.shutdown_event.set()

        # Закрываем сокеты, чтобы разблокировать accept/recvfrom
        for sock in (self.tcp_server_socket, self.udp_discovery_socket, self.udp_broadcast_socket):
            if sock:
                try:
                    sock.close()
                except OSError:
                    pass

        # Ждём завершения всех потоков
        for t in list(self.threads):
            if t.is_alive():
                t.join(timeout=3.0)

        logging.info("Завершение выполнено. Выход.")
        print("\n[INFO] Приложение остановлено корректно.")

    # --------------------------------------------------------
    # 3.8. Консольный интерфейс (главный поток)
    # --------------------------------------------------------
    def run_cli(self):
        print("=" * 60)
        print(f"P2P Мессенджер | Узел: {self.node_name}")
        print(f"TCP-порт: {self.tcp_port} | UDP-обнаружение: {self.config['udp_discovery_port']}")
        print("Команды:")
        print("  /peers          — показать обнаруженных пиров")
        print("  /send <N> <txt> — отправить сообщение пиру №N")
        print("  /all <txt>      — отправить всем пирам")
        print("  /log            — показать историю сообщений")
        print("  /quit           — выйти")
        print("=" * 60)

        while not self.shutdown_event.is_set():
            try:
                line = input("> ").strip()
            except (EOFError, KeyboardInterrupt):
                self.shutdown()
                break

            if not line:
                continue

            if line == "/quit":
                self.shutdown()
                break
            elif line == "/peers":
                peers = self._get_peers_snapshot()
                if not peers:
                    print("[INFO] Пока никого не обнаружено. Подожди несколько секунд.")
                else:
                    print("[ПИРЫ]")
                    for i, p in enumerate(peers, 1):
                        print(f"  {i}. {p['name']} — {p['ip']}:{p['tcp_port']} (last seen: {time.strftime('%H:%M:%S', time.localtime(p['last_seen']))})")
            elif line.startswith("/send "):
                parts = line.split(maxsplit=2)
                if len(parts) < 3:
                    print("[ОШИБКА] Формат: /send <номер пира> <текст>")
                    continue
                try:
                    idx = int(parts[1]) - 1
                except ValueError:
                    print("[ОШИБКА] Номер пира должен быть числом.")
                    continue
                peers = self._get_peers_snapshot()
                if idx < 0 or idx >= len(peers):
                    print("[ОШИБКА] Нет пира с таким номером. Используй /peers.")
                    continue
                self.send_message_to_peer(peers[idx], parts[2])
            elif line.startswith("/all "):
                text = line[len("/all "):]
                peers = self._get_peers_snapshot()
                if not peers:
                    print("[INFO] Нет пиров для отправки.")
                    continue
                for p in peers:
                    self.send_message_to_peer(p, text)
            elif line == "/log":
                with self.messages_lock:
                    if not self.messages:
                        print("[INFO] История пуста.")
                    else:
                        print("[ИСТОРИЯ]")
                        for m in self.messages:
                            direction = "->" if m["direction"] == "OUT" else "<-"
                            addr = m.get("to_addr") or m.get("from_addr") or ""
                            print(f"  {direction} {m['timestamp']} | {m['sender']} | {addr}")
                            print(f"      {m['text']}")
            else:
                # Если введён просто текст — отправляем всем
                peers = self._get_peers_snapshot()
                if not peers:
                    print("[INFO] Нет пиров. Подожди обнаружения.")
                else:
                    for p in peers:
                        self.send_message_to_peer(p, line)


# ============================================================
# 4. ТОЧКА ВХОДА
# ============================================================

def main():
    setup_logging()
    app = P2PMessenger()

    def signal_handler(sig, frame):
        logging.info("Получен сигнал %s", sig)
        app.shutdown()

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    try:
        app.start()
        app.run_cli()
    except Exception as e:
        logging.critical("Критическая ошибка в главном потоке: %s", e, exc_info=True)
    finally:
        app.shutdown()


if __name__ == "__main__":
    main()