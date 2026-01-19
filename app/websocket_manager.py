"""
WebSocket连接管理器
用于实时推送设备数据到Web端
"""

import json
import asyncio
import websockets
from websockets.server import WebSocketServerProtocol
from typing import Set, Dict, Any
import logging
from datetime import datetime

logger = logging.getLogger(__name__)

class WebSocketManager:
    """WebSocket连接管理器"""
    
    def __init__(self):
        # 存储所有活跃的WebSocket连接
        self.connections: Set[WebSocketServerProtocol] = set()
        # 存储连接的用户信息
        self.connection_info: Dict[WebSocketServerProtocol, Dict[str, Any]] = {}
        
    async def register(self, websocket: WebSocketServerProtocol, user_info: Dict[str, Any] = None):
        """注册新的WebSocket连接"""
        self.connections.add(websocket)
        self.connection_info[websocket] = user_info or {}
        
        logger.info(f"WebSocket连接已注册，当前连接数: {len(self.connections)}")
        
        # 发送欢迎消息
        await self.send_to_connection(websocket, {
            "type": "welcome",
            "message": "WebSocket连接已建立",
            "timestamp": datetime.now().isoformat(),
            "connection_count": len(self.connections)
        })
    
    async def unregister(self, websocket: WebSocketServerProtocol):
        """注销WebSocket连接"""
        if websocket in self.connections:
            self.connections.remove(websocket)
            if websocket in self.connection_info:
                del self.connection_info[websocket]
            
            logger.info(f"WebSocket连接已注销，当前连接数: {len(self.connections)}")
    
    async def send_to_connection(self, websocket: WebSocketServerProtocol, message: Dict[str, Any]):
        """向指定连接发送消息"""
        try:
            await websocket.send(json.dumps(message, ensure_ascii=False))
        except websockets.exceptions.ConnectionClosed:
            await self.unregister(websocket)
        except Exception as e:
            logger.error(f"发送消息失败: {e}")
            await self.unregister(websocket)
    
    async def broadcast(self, message: Dict[str, Any], exclude: WebSocketServerProtocol = None):
        """广播消息到所有连接"""
        if not self.connections:
            return
        
        # 准备要发送的消息
        broadcast_message = {
            **message,
            "timestamp": datetime.now().isoformat(),
            "connection_count": len(self.connections)
        }
        
        # 发送到所有连接（除了排除的连接）
        disconnected = set()
        for websocket in self.connections:
            if websocket != exclude:
                try:
                    await websocket.send(json.dumps(broadcast_message, ensure_ascii=False))
                except websockets.exceptions.ConnectionClosed:
                    disconnected.add(websocket)
                except Exception as e:
                    logger.error(f"广播消息失败: {e}")
                    disconnected.add(websocket)
        
        # 清理断开的连接
        for websocket in disconnected:
            await self.unregister(websocket)
    
    async def broadcast_device_energy_update(self, device_id: str, energy_data: Dict[str, Any]):
        """广播设备能源数据更新"""
        message = {
            "type": "device_energy_update",
            "device_id": device_id,
            "data": energy_data
        }
        await self.broadcast(message)
    
    async def broadcast_device_status_update(self, device_id: str, status_data: Dict[str, Any]):
        """广播设备状态更新"""
        message = {
            "type": "device_status_update",
            "device_id": device_id,
            "data": status_data
        }
        await self.broadcast(message)
    
    async def broadcast_device_warning(self, device_id: str, warning_data: Dict[str, Any]):
        """广播设备警告信息"""
        message = {
            "type": "device_warning",
            "device_id": device_id,
            "data": warning_data
        }
        await self.broadcast(message)
    
    async def broadcast_system_message(self, message_type: str, content: str, level: str = "info"):
        """广播系统消息"""
        message = {
            "type": "system_message",
            "message_type": message_type,
            "content": content,
            "level": level
        }
        await self.broadcast(message)
    
    def get_connection_count(self) -> int:
        """获取当前连接数"""
        return len(self.connections)
    
    def get_connection_info(self) -> Dict[str, Any]:
        """获取连接信息统计"""
        return {
            "total_connections": len(self.connections),
            "connections": [
                {
                    "id": id(conn),
                    "info": self.connection_info.get(conn, {})
                }
                for conn in self.connections
            ]
        }

# 全局WebSocket管理器实例
websocket_manager = WebSocketManager()

async def websocket_handler(websocket: WebSocketServerProtocol, path: str):
    """WebSocket连接处理器"""
    # 注册连接
    await websocket_manager.register(websocket)
    
    try:
        # 监听客户端消息
        async for message in websocket:
            try:
                data = json.loads(message)
                await handle_client_message(websocket, data)
            except json.JSONDecodeError:
                await websocket_manager.send_to_connection(websocket, {
                    "type": "error",
                    "message": "无效的JSON格式"
                })
            except Exception as e:
                logger.error(f"处理客户端消息失败: {e}")
                await websocket_manager.send_to_connection(websocket, {
                    "type": "error",
                    "message": f"处理消息失败: {str(e)}"
                })
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        # 注销连接
        await websocket_manager.unregister(websocket)

async def handle_client_message(websocket: WebSocketServerProtocol, data: Dict[str, Any]):
    """处理客户端发送的消息"""
    message_type = data.get("type")
    
    if message_type == "ping":
        # 心跳检测
        await websocket_manager.send_to_connection(websocket, {
            "type": "pong",
            "timestamp": datetime.now().isoformat()
        })
    
    
    elif message_type == "subscribe":
        # 订阅特定设备数据
        device_id = data.get("device_id")
        if device_id:
            # 更新连接信息
            if websocket in websocket_manager.connection_info:
                websocket_manager.connection_info[websocket]["subscribed_device"] = device_id
            
            await websocket_manager.send_to_connection(websocket, {
                "type": "subscription_confirmed",
                "device_id": device_id,
                "message": f"已订阅设备 {device_id} 的数据更新"
            })
    
    elif message_type == "unsubscribe":
        # 取消订阅
        if websocket in websocket_manager.connection_info:
            websocket_manager.connection_info[websocket].pop("subscribed_device", None)
        
        await websocket_manager.send_to_connection(websocket, {
            "type": "unsubscription_confirmed",
            "message": "已取消订阅"
        })
    
    elif message_type == "get_status":
        # 获取系统状态
        await websocket_manager.send_to_connection(websocket, {
            "type": "system_status",
            "data": websocket_manager.get_connection_info()
        })
    
    else:
        # 未知消息类型
        await websocket_manager.send_to_connection(websocket, {
            "type": "error",
            "message": f"未知的消息类型: {message_type}"
        })

def start_websocket_server(host: str = "localhost", port: int = 8765):
    """启动WebSocket服务器"""
    logger.info(f"启动WebSocket服务器: ws://{host}:{port}")
    
    return websockets.serve(
        websocket_handler,
        host,
        port,
        ping_interval=30,  # 30秒心跳检测
        ping_timeout=10,   # 10秒心跳超时
        close_timeout=10   # 10秒关闭超时
    )
