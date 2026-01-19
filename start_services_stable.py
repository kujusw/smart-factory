#!/usr/bin/env python3
"""
稳定版启动脚本
解决Flask线程启动问题
"""

import asyncio
import logging
import os
import sys
import websockets
import json
import random
from datetime import datetime
from multiprocessing import Process

# 添加项目根目录到 Python 路径
project_root = os.path.dirname(os.path.abspath(__file__))
sys.path.append(project_root)

# 加载环境变量
from dotenv import load_dotenv
load_dotenv()

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# 全局WebSocket连接管理器
class WebSocketManager:
    def __init__(self):
        self.connections = set()
        self.connection_info = {}
    
    async def register(self, websocket, user_info=None):
        self.connections.add(websocket)
        self.connection_info[websocket] = user_info or {}
        logger.info(f"WebSocket连接已注册，当前连接数: {len(self.connections)}")
    
    async def unregister(self, websocket):
        if websocket in self.connections:
            self.connections.remove(websocket)
            if websocket in self.connection_info:
                del self.connection_info[websocket]
            logger.info(f"WebSocket连接已注销，当前连接数: {len(self.connections)}")
    
    async def broadcast(self, message, exclude=None):
        if not self.connections:
            return
        
        disconnected = set()
        for websocket in self.connections:
            if websocket != exclude:
                try:
                    await websocket.send(json.dumps(message, ensure_ascii=False))
                except websockets.exceptions.ConnectionClosed:
                    disconnected.add(websocket)
                except Exception as e:
                    logger.error(f"广播消息失败: {e}")
                    disconnected.add(websocket)
        
        for websocket in disconnected:
            await self.unregister(websocket)
    
    async def broadcast_energy_update(self, device_id, energy_data):
        message = {
            "type": "device_energy_update",
            "device_id": device_id,
            "data": energy_data,
            "timestamp": datetime.now().isoformat()
        }
        await self.broadcast(message)
    
    async def broadcast_warning(self, device_id, warning_data):
        message = {
            "type": "device_warning",
            "device_id": device_id,
            "data": warning_data,
            "timestamp": datetime.now().isoformat()
        }
        await self.broadcast(message)

# 全局WebSocket管理器
ws_manager = WebSocketManager()

def start_flask_app():
    """在独立进程中启动Flask应用"""
    try:
        from app import create_app
        
        app = create_app()
        
        # 获取配置
        host = os.getenv('FLASK_HOST', '0.0.0.0')
        port = int(os.getenv('FLASK_PORT', 5000))
        
        logger.info(f"启动Flask服务器: http://{host}:{port}")
        
        # 使用生产级WSGI服务器
        app.run(
            host=host, 
            port=port, 
            debug=False,
            threaded=True,
            use_reloader=False,
            use_debugger=False
        )
        
    except Exception as e:
        logger.error(f"Flask服务器启动失败: {e}")
        import traceback
        logger.error(f"错误详情: {traceback.format_exc()}")

async def websocket_handler(websocket, path):
    """WebSocket处理器"""
    client_address = websocket.remote_address
    logger.info(f"新连接: {client_address}")
    
    # 注册连接
    await ws_manager.register(websocket)
    
    try:
        # 发送欢迎消息
        welcome_message = {
            "type": "welcome",
            "message": "WebSocket连接成功！",
            "timestamp": datetime.now().isoformat(),
            "client_address": f"{client_address[0]}:{client_address[1]}",
            "connection_count": len(ws_manager.connections)
        }
        await websocket.send(json.dumps(welcome_message, ensure_ascii=False))
        
        # 监听客户端消息
        async for message in websocket:
            logger.info(f"收到消息: {message}")
            
            try:
                data = json.loads(message)
                message_type = data.get('type', 'unknown')
                
                if message_type == 'ping':
                    pong_message = {
                        "type": "pong",
                        "timestamp": datetime.now().isoformat()
                    }
                    await websocket.send(json.dumps(pong_message, ensure_ascii=False))
                
                elif message_type == 'subscribe':
                    device_id = data.get('device_id')
                    if device_id:
                        ws_manager.connection_info[websocket]["subscribed_device"] = device_id
                        await websocket.send(json.dumps({
                            "type": "subscription_confirmed",
                            "device_id": device_id,
                            "message": f"已订阅设备 {device_id} 的数据更新"
                        }))
                
                elif message_type == 'test':
                    test_response = {
                        "type": "test_response",
                        "message": "测试消息收到！",
                        "timestamp": datetime.now().isoformat()
                    }
                    await websocket.send(json.dumps(test_response, ensure_ascii=False))
                
                else:
                    echo_message = {
                        "type": "echo",
                        "message": "消息已收到",
                        "timestamp": datetime.now().isoformat(),
                        "original": data
                    }
                    await websocket.send(json.dumps(echo_message, ensure_ascii=False))
                    
            except json.JSONDecodeError:
                text_response = {
                    "type": "text_response",
                    "message": f"收到文本消息: {message}",
                    "timestamp": datetime.now().isoformat()
                }
                await websocket.send(json.dumps(text_response, ensure_ascii=False))
                
    except websockets.exceptions.ConnectionClosed:
        logger.info(f"连接已关闭: {client_address}")
    except Exception as e:
        logger.error(f"处理连接时出错: {e}")
    finally:
        await ws_manager.unregister(websocket)

async def start_websocket_server():
    """启动WebSocket服务器"""
    try:
        host = os.getenv('WEBSOCKET_HOST', '0.0.0.0')
        port = int(os.getenv('WEBSOCKET_PORT', 8765))
        
        logger.info(f"启动WebSocket服务器: ws://{host}:{port}")
        
        server = await websockets.serve(
            websocket_handler,
            host,
            port,
            ping_interval=30,
            ping_timeout=10,
            close_timeout=10
        )
        
        logger.info("✅ WebSocket服务器启动成功！")
        await server.wait_closed()
        
    except Exception as e:
        logger.error(f"WebSocket服务器启动失败: {e}")

def generate_energy_data(device_id, base_power=1000):
    """生成模拟能源数据"""
    power_variation = random.uniform(0.8, 1.2)
    current_power = base_power * power_variation
    
    warnings = []
    if current_power > 1500:
        warnings.append({
            "type": "yellow",
            "level": "warning",
            "message": f"功率超出黄色警告阈值！当前功率: {current_power:.1f}W，阈值: 1500.0W",
            "current_value": current_power,
            "threshold": 1500.0,
            "exceeded_by": round(current_power - 1500.0, 2)
        })
    
    if current_power > 2000:
        warnings.append({
            "type": "red",
            "level": "critical",
            "message": f"功率超出红色警告阈值！当前功率: {current_power:.1f}W，阈值: 2000.0W",
            "current_value": current_power,
            "threshold": 2000.0,
            "exceeded_by": round(current_power - 2000.0, 2)
        })
    
    return {
        "timestamp": datetime.now().isoformat(),
        "current": random.uniform(5, 15),
        "total_current": random.uniform(10, 25),
        "power": current_power * 0.7,
        "total_power": current_power,
        "voltage": 220.0,
        "power_factor": random.uniform(0.85, 0.98),
        "energy": random.uniform(100, 500),
        "warnings": warnings
    }

async def simulate_device_data():
    """模拟设备数据上报"""
    logger.info("🔄 开始模拟设备数据上报")
    
    devices = [
        {"id": "device_001", "name": "生产线设备A", "base_power": 1200},
        {"id": "device_002", "name": "生产线设备B", "base_power": 800},
        {"id": "device_003", "name": "生产线设备C", "base_power": 1500},
        {"id": "virtual_device_001", "name": "虚拟设备组1", "base_power": 2000}
    ]
    
    while True:
        try:
            for device in devices:
                # 生成能源数据
                energy_data = generate_energy_data(device["id"], device["base_power"])
                
                # 广播能源数据
                await ws_manager.broadcast_energy_update(device["id"], energy_data)
                
                # 如果有警告，也广播警告信息
                if energy_data["warnings"]:
                    for warning in energy_data["warnings"]:
                        await ws_manager.broadcast_warning(device["id"], warning)
                
                # 等待一下
                await asyncio.sleep(2)
            
            # 轮次间隔
            await asyncio.sleep(5)
            
        except Exception as e:
            logger.error(f"模拟设备数据出错: {e}")
            await asyncio.sleep(5)

async def main():
    """主函数"""
    logger.info("=" * 60)
    logger.info("启动智能工厂稳定版服务")
    logger.info("=" * 60)
    
    try:
        # 在独立进程中启动Flask应用
        flask_process = Process(target=start_flask_app)
        flask_process.start()
        logger.info("Flask应用已在独立进程中启动")
        
        # 等待一下让Flask启动
        await asyncio.sleep(3)
        
        # 启动WebSocket服务器
        logger.info("启动WebSocket服务器...")
        websocket_task = asyncio.create_task(start_websocket_server())
        
        # 启动设备数据模拟
        logger.info("启动设备数据模拟...")
        simulator_task = asyncio.create_task(simulate_device_data())
        
        # 等待所有任务
        await asyncio.gather(
            websocket_task,
            simulator_task,
            return_exceptions=True
        )
        
    except KeyboardInterrupt:
        logger.info("收到中断信号，正在停止所有服务...")
        if 'flask_process' in locals():
            flask_process.terminate()
            flask_process.join()
    except Exception as e:
        logger.error(f"服务运行失败: {e}")
        import traceback
        logger.error(f"错误详情: {traceback.format_exc()}")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("程序被用户中断")
    except Exception as e:
        logger.error(f"程序运行失败: {e}")
