#!/usr/bin/env python3
"""
Kafka 消费者服务
从 Kafka 消费消息并写入 TimescaleDB 数据库
"""

import json
import logging
import os
import sys
import time
import asyncio
from datetime import datetime
from typing import Dict, Any, Optional

from kafka import KafkaConsumer
from kafka.errors import KafkaError
import psycopg2
from psycopg2.extras import RealDictCursor
from psycopg2.pool import SimpleConnectionPool

# 添加项目根目录到 Python 路径
project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(project_root)

# 加载环境变量
from dotenv import load_dotenv
# 加载项目根目录的 .env 文件
env_path = os.path.join(project_root, '.env')
load_dotenv(env_path)

# 导入Redis广播器
from services.redis_broadcaster import redis_broadcaster

print(f"[DEBUG] 加载环境变量文件: {env_path}")
print(f"[DEBUG] 文件是否存在: {os.path.exists(env_path)}")
print(f"[DEBUG] 当前数据库配置：")
print(f"DB_HOST={os.getenv('DB_HOST')}")
print(f"DB_PORT={os.getenv('DB_PORT')}")
print(f"DB_USER={os.getenv('DB_USER')}")
print(f"DB_NAME={os.getenv('DB_NAME')}")
print(f"DB_PASSWORD={'***' if os.getenv('DB_PASSWORD') else 'None'}")

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class KafkaDataConsumer:
    """Kafka 数据消费者"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.consumer = None
        self.db_pool = None
        self.running = False
        self.setup_kafka_consumer()
        self.setup_database_pool()
    
    def broadcast_energy_data(self, device_id: str, current: float, power: float = None):
        """通过Redis广播能源数据"""
        try:
            success = redis_broadcaster.broadcast_energy_data(device_id, current, power)
            if success:
                logger.info(f"Redis广播能源数据成功: {device_id}, current={current}, power={power}")
            else:
                logger.error(f"Redis广播能源数据失败: {device_id}")
            
        except Exception as e:
            logger.error(f"Redis广播能源数据异常: {e}")
    
    def setup_kafka_consumer(self):
        """设置 Kafka 消费者"""
        try:
            self.consumer = KafkaConsumer(
                'device_events',
                'energy_data',
                bootstrap_servers=self.config['KAFKA_BOOTSTRAP_SERVERS'].split(','),
                auto_offset_reset='latest',
                enable_auto_commit=True,
                auto_commit_interval_ms=1000,
                group_id='smart_factory_consumer',
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                key_deserializer=lambda x: x.decode('utf-8') if x else None,
                consumer_timeout_ms=1000
            )
            logger.info("Kafka Consumer 初始化成功")
        except Exception as e:
            logger.error(f"Kafka Consumer 初始化失败: {e}")
            raise
    
    def setup_database_pool(self):
        """设置数据库连接池"""
        try:
            self.db_pool = SimpleConnectionPool(
                1, 10,  # 最小和最大连接数
                host=self.config['DB_HOST'],
                port=self.config['DB_PORT'],
                database=self.config['DB_NAME'],
                user=self.config['DB_USER'],
                password=self.config['DB_PASSWORD']
            )
            logger.info("数据库连接池初始化成功")
        except Exception as e:
            logger.error(f"数据库连接池初始化失败: {e}")
            raise
    
    def get_db_connection(self):
        """获取数据库连接"""
        return self.db_pool.getconn()
    
    def return_db_connection(self, conn):
        """归还数据库连接"""
        self.db_pool.putconn(conn)
    
    def process_device_event(self, message: Dict[str, Any]):
        """处理设备事件消息"""
        message_type = message.get('message_type')
        data = message.get('data', {})

        print(f"[DEBUG] 处理设备事件: {message_type}")
        print(f"[DEBUG] 数据: {data}")
        
        if message_type == 'device_join':
            self.handle_device_join(data)
        elif message_type == 'device_status':
            self.handle_device_status(data)
        else:
            logger.warning(f"未知的设备事件类型: {message_type}")
    
    def process_energy_data(self, message: Dict[str, Any]):
        """处理能源数据消息"""
        data = message.get('data', {})
        self.handle_energy_data(data)
    
    def handle_device_join(self, data: Dict[str, Any]):
        """处理设备加入事件"""
        dev_eui = data.get('devEUI')
        if not dev_eui:
            logger.error("设备加入事件缺少 devEUI")
            return
        
        logger.info(f"处理设备加入: {data.get('deviceName')} ({dev_eui})")
        
        conn = None
        try:
            conn = self.get_db_connection()
            cursor = conn.cursor()
            
            # 检查设备是否已存在
            cursor.execute(
                "SELECT id FROM devices WHERE id = %s",
                (dev_eui,)
            )
            existing_device = cursor.fetchone()
            
            if existing_device:
                logger.info(f"设备已存在: {dev_eui}")
                # 更新最后活跃时间
                cursor.execute(
                    """
                    UPDATE devices 
                    SET last_seen = %s, device_status = 1, updated_at = %s
                    WHERE id = %s
                    """,
                    (datetime.utcnow(), datetime.utcnow(), dev_eui)
                )
            else:
                # 创建新设备
                cursor.execute(
                    """
                    INSERT INTO devices (id, dev_addr, device_name, application_id, 
                                       application_name, device_status, first_seen, last_seen,
                                       created_at, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        dev_eui,
                        data.get('devAddr'),
                        data.get('deviceName', 'Unknown Device'),
                        data.get('applicationID', '1'),
                        data.get('applicationName'),
                        1,  # device_status: online
                        datetime.utcnow(),  # first_seen
                        datetime.utcnow(),  # last_seen
                        datetime.utcnow(),  # created_at
                        datetime.utcnow()   # updated_at
                    )
                )
                logger.info(f"创建新设备: {data.get('deviceName')} ({dev_eui})")
            
            conn.commit()
            
        except Exception as e:
            logger.error(f"处理设备加入事件时出错: {e}")
            if conn:
                conn.rollback()
        finally:
            if conn:
                cursor.close()
                self.return_db_connection(conn)
    
    def handle_device_status(self, data: Dict[str, Any]):
        """处理设备状态更新"""
        dev_eui = data.get('devEUI')
        if not dev_eui:
            logger.error("设备状态事件缺少 devEUI")
            return
        
        logger.info(f"处理设备状态更新: {dev_eui}")
        
        conn = None
        try:
            conn = self.get_db_connection()
            cursor = conn.cursor()
            
            # 检查设备是否存在
            cursor.execute(
                "SELECT id FROM devices WHERE id = %s",
                (dev_eui,)
            )
            existing_device = cursor.fetchone()
            
            if not existing_device:
                # 设备不存在，创建新设备
                logger.info(f"设备不存在，创建新设备: {dev_eui}")
                cursor.execute(
                    """
                    INSERT INTO devices (id, device_name, application_id, 
                                       device_status, first_seen, last_seen,
                                       created_at, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        dev_eui,
                        data.get('deviceName', 'Unknown Device'),
                        data.get('applicationID', '1'),
                        data.get('device_status', 1),  # device_status
                        datetime.utcnow(),  # first_seen
                        datetime.utcnow(),  # last_seen
                        datetime.utcnow(),  # created_at
                        datetime.utcnow()   # updated_at
                    )
                )
                logger.info(f"创建新设备成功: {dev_eui}")
                conn.commit()
            
            # 更新设备状态
            cursor.execute(
                """
                UPDATE devices 
                SET device_status = %s, ipso_version = %s, last_seen = %s, updated_at = %s
                WHERE id = %s
                """,
                (
                    data.get('device_status', 1),
                    data.get('ipso_version'),
                    datetime.utcnow(),
                    datetime.utcnow(),
                    dev_eui
                )
            )
            
            logger.info(f"设备状态更新成功: {dev_eui}")
            conn.commit()
            
        except Exception as e:
            logger.error(f"处理设备状态更新时出错: {e}")
            if conn:
                conn.rollback()
        finally:
            if conn:
                cursor.close()
                self.return_db_connection(conn)
    
    def handle_energy_data(self, data: Dict[str, Any]):
        """处理能源数据"""
        dev_eui = data.get('devEUI')
        if not dev_eui:
            logger.error("能源数据缺少 devEUI")
            return
        
        logger.info(f"处理能源数据: {dev_eui}")
        # 验证至少有一个电流值
        current = data.get('current')
        total_current = data.get('total_current')
        if not current and not total_current:
            logger.error(f"能源数据缺少电流值: {dev_eui}, 数据: {data}")
            return
        
        conn = None
        try:
            conn = self.get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            
            # 获取设备ID
            cursor.execute(
                "SELECT id FROM devices WHERE id = %s",
                (dev_eui,)
            )
            device_record = cursor.fetchone()
            
            if not device_record:
                # 设备不存在，先创建设备
                logger.info(f"设备不存在，创建新设备后再记录能源数据: {dev_eui}")
                
                # 切换到普通游标创建设备
                cursor.close()
                cursor = conn.cursor()
                
                cursor.execute(
                    """
                    INSERT INTO devices (id, device_name, application_id, 
                                       device_status, first_seen, last_seen,
                                       created_at, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING id
                    """,
                    (
                        dev_eui,
                        data.get('deviceName', 'Unknown Device'),
                        data.get('applicationID', ''),
                        1,  # device_status: online
                        datetime.utcnow(),  # first_seen
                        datetime.utcnow(),  # last_seen
                        datetime.utcnow(),  # created_at
                        datetime.utcnow()   # updated_at
                    )
                )
                device_id = cursor.fetchone()[0]
                logger.info(f"创建新设备成功: {dev_eui}, ID: {device_id}")
                conn.commit()
                
                # 重新切换回字典游标
                cursor.close()
                cursor = conn.cursor(cursor_factory=RealDictCursor)
            else:
                device_id = device_record['id']
            
            # 插入能源数据
            cursor.execute(
                """
                INSERT INTO energy_data (device_id, current, total_current, raw_data)
                VALUES (%s, %s, %s, %s)
                """,
                (
                    device_id,
                    data.get('current'),
                    data.get('total_current'),
                    json.dumps(data)  # 存储原始数据
                )
            )
            
            # 更新设备最后活跃时间
            cursor.execute(
                """
                UPDATE devices 
                SET last_seen = %s, device_status = 1, updated_at = %s
                WHERE id = %s
                """,
                (datetime.utcnow(), datetime.utcnow(), device_id)
            )
            
            conn.commit()
            logger.info(f"能源数据记录成功: {dev_eui}")
            
            # 通过Redis广播能源数据
            try:
                current_value = data.get('current')
                power_value = data.get('power')  # 如果有功率数据
                
                if current_value is not None:
                    self.broadcast_energy_data(device_id, current_value, power_value)
                        
            except Exception as broadcast_error:
                logger.error(f"Redis广播失败: {broadcast_error}")
            
        except Exception as e:
            logger.error(f"处理能源数据时出错: {e}")
            if conn:
                conn.rollback()
        finally:
            if conn:
                cursor.close()
                self.return_db_connection(conn)
    
    def start(self):
        """启动消费者"""
        logger.info("启动 Kafka 消费者...")
        
        self.running = True
        
        try:
            while self.running:
                try:
                    # 使用 poll 方法，设置超时时间
                    message_pack = self.consumer.poll(timeout_ms=1000)
                    
                    if message_pack:
                        for topic_partition, messages in message_pack.items():
                            for message in messages:
                                try:
                                    topic = message.topic
                                    value = message.value
                                    key = message.key
                                    
                                    logger.debug(f"收到消息 - Topic: {topic}, Key: {key}")
                                    
                                    if topic == 'device_events':
                                        self.process_device_event(value)
                                    elif topic == 'energy_data':
                                        self.process_energy_data(value)
                                    else:
                                        logger.warning(f"未知主题: {topic}")
                                        
                                except Exception as e:
                                    logger.error(f"处理消息时出错: {e}")
                                    continue
                    else:
                        # 没有消息时，记录心跳
                        logger.debug("等待消息中...")
                        
                except Exception as e:
                    logger.error(f"轮询消息时出错: {e}")
                    time.sleep(5)  # 出错时等待5秒再重试
                    continue
                    
        except KeyboardInterrupt:
            logger.info("收到中断信号，正在关闭...")
        except Exception as e:
            logger.error(f"Kafka 消费者运行时出错: {e}")
            raise
        finally:
            self.stop()
    
    def stop(self):
        """停止消费者"""
        logger.info("正在停止 Kafka 消费者...")
        
        self.running = False
        
        if self.consumer:
            self.consumer.close()
        
        if self.db_pool:
            self.db_pool.closeall()
        
        logger.info("Kafka 消费者已停止")

def main():
    """主函数"""
    try:
        # 在数据库连接代码前添加
        print(f"[DEBUG] 当前数据库配置：")
        print(f"DB_HOST={os.getenv('DB_HOST')}")
        print(f"DB_PORT={os.getenv('DB_PORT')}")
        print(f"DB_USER={os.getenv('DB_USER')}")
        print(f"DB_NAME={os.getenv('DB_NAME')}")
        print(f"DB_PASSWORD={'***' if os.getenv('DB_PASSWORD') else 'None'}")

        # 配置信息 - 使用 postgres 用户
        config = {
            'KAFKA_BOOTSTRAP_SERVERS': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
            'DB_HOST': os.getenv('DB_HOST', 'localhost'),
            'DB_PORT': int(os.getenv('DB_PORT', 5432)),
            'DB_NAME': os.getenv('DB_NAME', 'smart_factory'),
            'DB_USER': os.getenv('DB_USER', 'postgres'),  # 使用 postgres 用户
            'DB_PASSWORD': os.getenv('DB_PASSWORD', 'your_postgres_password')  # 需要设置实际密码
        }
        
        print(f"[DEBUG] 使用的配置: {dict((k, v if k != 'DB_PASSWORD' else '***') for k, v in config.items())}")
        
        # 创建并启动消费者
        consumer = KafkaDataConsumer(config)
        consumer.start()
        
    except KeyboardInterrupt:
        logger.info("接收到中断信号，正在停止...")
    except Exception as e:
        logger.error(f"启动失败: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

if __name__ == '__main__':
    main()
