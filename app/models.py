from datetime import datetime
from app import db

class Location(db.Model):
    """位置表"""
    __tablename__ = 'locations'

    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(255), unique=True, nullable=False)
    building = db.Column(db.String(255), nullable=True)
    tenant = db.Column(db.String(255), nullable=True)
    area = db.Column(db.Integer, nullable=True)

    def __repr__(self):
        return f'<Location {self.name}({self.id})>'

    def to_dict(self):
        return {
            'id': self.id,
            'name': self.name,
            'building': self.building,
            'tenant': self.tenant,
            'area': self.area
        }

class MQTTUser(db.Model):
    """MQTT 用户表"""
    __tablename__ = 'mqtt_user'
    
    id = db.Column(db.Integer, primary_key=True)
    username = db.Column(db.String(100), unique=True, nullable=False)
    password_hash = db.Column(db.String(100), nullable=False)
    salt = db.Column(db.String(100), nullable=False)
    is_superuser = db.Column(db.Boolean, default=False)
    created = db.Column(db.DateTime, default=datetime.utcnow)

    def __repr__(self):
        return f'<MQTTUser {self.username}>'
    
    def to_dict(self):
        return {
            'id': self.id,
            'username': self.username,
            'is_superuser': self.is_superuser,
            'created': self.created.isoformat() if self.created else None
        }

class Device(db.Model):
    """设备表"""
    __tablename__ = 'devices'
    
    id = db.Column(db.String(50), primary_key=True)
    location_id = db.Column(db.Integer, nullable=True)
    dev_addr = db.Column(db.String(8), nullable=True)
    device_name = db.Column(db.String(100), nullable=False)
    device_type = db.Column(db.String(50), nullable=True)
    application_id = db.Column(db.String(10), nullable=False)
    application_name = db.Column(db.String(50), nullable=True)
    device_status = db.Column(db.Integer, default=1)  # 1: online, 0: offline
    ipso_version = db.Column(db.String(20), nullable=True)
    first_seen = db.Column(db.DateTime, default=datetime.utcnow)
    last_seen = db.Column(db.DateTime, default=datetime.utcnow)
    warning_yellow_threshold = db.Column(db.Float, nullable=True)  # 黄色警告阈值 (W) - 未设置时不发出警告
    warning_red_threshold = db.Column(db.Float, nullable=True)     # 红色警告阈值 (W) - 未设置时不发出警告
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    
    # 关系
    energy_data = db.relationship('EnergyData', backref='device', lazy='dynamic')
    
    # 虚拟设备关系
    virtual_associations = db.relationship(
        'DeviceAssociation', 
        foreign_keys='DeviceAssociation.virtual_device_id',
        backref='virtual_device',
        lazy='dynamic',
        cascade='all, delete-orphan'
    )
    
    # 真实设备关系
    real_associations = db.relationship(
        'DeviceAssociation',
        foreign_keys='DeviceAssociation.real_device_id', 
        backref='real_device',
        lazy='dynamic',
        cascade='all, delete-orphan'
    )
    
    def __repr__(self):
        return f'<Device {self.device_name}({self.id})>'
    
    def to_dict(self):
        return {
            'id': self.id,
            'location_id': self.location_id,
            'dev_addr': self.dev_addr,
            'device_name': self.device_name,
            'device_type': self.device_type,
            'application_id': self.application_id,
            'application_name': self.application_name,
            'device_status': self.device_status,
            'ipso_version': self.ipso_version,
            'first_seen': self.first_seen.isoformat() if self.first_seen else None,
            'last_seen': self.last_seen.isoformat() if self.last_seen else None,
            'warning_yellow_threshold': self.warning_yellow_threshold,
            'warning_red_threshold': self.warning_red_threshold,
            'created_at': self.created_at.isoformat() if self.created_at else None,
            'updated_at': self.updated_at.isoformat() if self.updated_at else None
        }

class DeviceAssociation(db.Model):
    """设备关联表 - 虚拟设备与真实设备的关联"""
    __tablename__ = 'device_associations'
    
    virtual_device_id = db.Column(db.String(50), db.ForeignKey('devices.id'), primary_key=True)
    real_device_id = db.Column(db.String(50), db.ForeignKey('devices.id'), primary_key=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    
    def __repr__(self):
        return f'<DeviceAssociation virtual:{self.virtual_device_id} -> real:{self.real_device_id}>'
    
    def to_dict(self):
        return {
            'virtual_device_id': self.virtual_device_id,
            'real_device_id': self.real_device_id,
            'created_at': self.created_at.isoformat() if self.created_at else None
        }

class EnergyData(db.Model):
    """能源数据表 - TimescaleDB 时间序列表"""
    __tablename__ = 'energy_data'
    
    id = db.Column(db.Integer, primary_key=True)
    device_id = db.Column(db.String(50), db.ForeignKey('devices.id'), nullable=False, index=True)
    timestamp = db.Column(db.DateTime, default=datetime.utcnow, nullable=False, index=True)
    
    # 电能数据字段（与数据库结构一致）
    current = db.Column(db.Float, nullable=True)  # 单相电流 (A)
    total_current = db.Column(db.Float, nullable=True)  # 总电流 (A)
    voltage = db.Column(db.Float, default=220.0)  # 电压 (V)
    power = db.Column(db.Float, nullable=True)  # 单相功率 (W) - 计算列
    total_power = db.Column(db.Float, nullable=True)  # 总功率 (W) - 计算列
    power_factor = db.Column(db.Float, nullable=True)  # 功率因数
    energy = db.Column(db.Float, nullable=True)  # 电能 (kWh)
    
    # 原始数据存储
    raw_data = db.Column(db.JSON, nullable=True)
    
    def __repr__(self):
        return f'<EnergyData device_id={self.device_id} timestamp={self.timestamp}>'
    
    def to_dict(self):
        return {
            'id': self.id,
            'device_id': self.device_id,
            'timestamp': self.timestamp.isoformat() if self.timestamp else None,
            'current': self.current,
            'total_current': self.total_current,
            'voltage': self.voltage,
            'power': self.power,
            'total_power': self.total_power,
            'power_factor': self.power_factor,
            'energy': self.energy,
            'raw_data': self.raw_data
        }

class ProdData(db.Model):
    """生产数据表 - SMT产线数据"""
    __tablename__ = 'prod_data'
    
    id = db.Column(db.Integer, primary_key=True)
    prod_no = db.Column(db.String(50), nullable=False, index=True)  # 工单号
    item_no = db.Column(db.String(50), nullable=True)  # 产品型号
    prod_qty = db.Column(db.Integer, nullable=True)  # 订单数量
    thread_no = db.Column(db.String(50), nullable=True, index=True)  # 线别
    finish_qty = db.Column(db.Integer, nullable=True)  # 完成数量
    missing_rate = db.Column(db.Integer, nullable=True)  # 损耗率
    end_date = db.Column(db.DateTime, nullable=True)  # 订单结束日期
    steel_date = db.Column(db.DateTime, nullable=True)  # 丝印时间
    steel_qty = db.Column(db.Integer, nullable=True)  # 丝印数量
    spi_total = db.Column(db.Integer, nullable=True)  # 锡膏检测数量
    spi_begin_time = db.Column(db.DateTime, nullable=True)  # 锡膏检测开始时间
    spi_end_time = db.Column(db.DateTime, nullable=True)  # 锡膏检测结束时间
    spi_fails = db.Column(db.Integer, nullable=True)  # 锡膏检测失败数量
    smt_total = db.Column(db.Integer, nullable=True)  # SMT 数量
    smt_begin_time = db.Column(db.DateTime, nullable=True)  # SMT 开始时间
    smt_end_time = db.Column(db.DateTime, nullable=True)  # SMT 结束时间
    aoi_total = db.Column(db.Integer, nullable=True)  # AOI 数量
    aoi_begin_time = db.Column(db.DateTime, nullable=True)  # AOI 开始时间
    aoi_end_time = db.Column(db.DateTime, nullable=True)  # AOI 结束时间
    aoi_fails = db.Column(db.Integer, nullable=True)  # AOI 失败数量
    record_sync_time = db.Column(db.DateTime, nullable=True)  # 记录同步时间
    plan_created_time = db.Column(db.DateTime, nullable=True)  # 计划创建时间
    use_qty = db.Column(db.Integer, nullable=True)  # 元件数
    plan_seq = db.Column(db.Integer, nullable=True)  # 计划 ID
    board_qty = db.Column(db.String(50), nullable=True)  # 板号：单面/B面/T面
    
    def __repr__(self):
        return f'<ProdData {self.prod_no}({self.thread_no})>'
    
    def to_dict(self):
        return {
            'id': self.id,
            'prod_no': self.prod_no,
            'item_no': self.item_no,
            'prod_qty': self.prod_qty,
            'thread_no': self.thread_no,
            'finish_qty': self.finish_qty,
            'missing_rate': self.missing_rate,
            'end_date': self.end_date.isoformat() if self.end_date else None,
            'steel_date': self.steel_date.isoformat() if self.steel_date else None,
            'steel_qty': self.steel_qty,
            'spi_total': self.spi_total,
            'spi_begin_time': self.spi_begin_time.isoformat() if self.spi_begin_time else None,
            'spi_end_time': self.spi_end_time.isoformat() if self.spi_end_time else None,
            'spi_fails': self.spi_fails,
            'smt_total': self.smt_total,
            'smt_begin_time': self.smt_begin_time.isoformat() if self.smt_begin_time else None,
            'smt_end_time': self.smt_end_time.isoformat() if self.smt_end_time else None,
            'aoi_total': self.aoi_total,
            'aoi_begin_time': self.aoi_begin_time.isoformat() if self.aoi_begin_time else None,
            'aoi_end_time': self.aoi_end_time.isoformat() if self.aoi_end_time else None,
            'aoi_fails': self.aoi_fails,
            'record_sync_time': self.record_sync_time.isoformat() if self.record_sync_time else None,
            'plan_created_time': self.plan_created_time.isoformat() if self.plan_created_time else None,
            'use_qty': self.use_qty,
            'plan_seq': self.plan_seq,
            'board_qty': self.board_qty
        }

class SMTLine(db.Model):
    """SMT线别表"""
    __tablename__ = 'smt_lines'
    
    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(255), nullable=False, unique=True)  # SMT线别名称
    location_id = db.Column(db.Integer, db.ForeignKey('locations.id'), nullable=True)  # 位置ID
    order_types = db.Column(db.String(255), nullable=True)  # 订单类型（JSON格式存储）
    
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    
    # 关系
    location = db.relationship('Location', backref='smt_lines')
    thresholds = db.relationship('SMTLineThreshold', backref='line', lazy='dynamic', cascade='all, delete-orphan')
    
    def __repr__(self):
        return f'<SMTLine {self.name}({self.id})>'
    
    def to_dict(self):
        return {
            'id': self.id,
            'name': self.name,
            'location_id': self.location_id,
            'location_name': self.location.name if self.location else None,
            'order_types': self.order_types,
            'created_at': self.created_at.isoformat() if self.created_at else None,
            'updated_at': self.updated_at.isoformat() if self.updated_at else None
        }


class SMTLineThreshold(db.Model):
    """SMT线别分档阈值表，每条线对应多个元件数档位(50/100/300/500/700)。"""
    __tablename__ = 'smt_line_thresholds'

    id = db.Column(db.Integer, primary_key=True)
    line_id = db.Column(db.Integer, db.ForeignKey('smt_lines.id'), nullable=False, index=True)
    order_type = db.Column(db.Integer, nullable=False)  # 50/100/300/500/700

    # 丝印
    silkscreen_prod_rate_yellow = db.Column(db.Float, nullable=True)
    silkscreen_prod_rate_red = db.Column(db.Float, nullable=True)

    # SPI
    spi_prod_rate_yellow = db.Column(db.Float, nullable=True)
    spi_prod_rate_red = db.Column(db.Float, nullable=True)
    spi_fail_rate_yellow = db.Column(db.Float, nullable=True)
    spi_fail_rate_red = db.Column(db.Float, nullable=True)

    # SMT
    smt_prod_rate_yellow = db.Column(db.Float, nullable=True)
    smt_prod_rate_red = db.Column(db.Float, nullable=True)

    # AOI
    aoi_prod_rate_yellow = db.Column(db.Float, nullable=True)
    aoi_prod_rate_red = db.Column(db.Float, nullable=True)
    aoi_fail_rate_yellow = db.Column(db.Float, nullable=True)
    aoi_fail_rate_red = db.Column(db.Float, nullable=True)

    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    __table_args__ = (
        db.UniqueConstraint('line_id', 'order_type', name='uq_line_order_type'),
    )

    def to_dict(self):
        return {
            'id': self.id,
            'line_id': self.line_id,
            'order_type': self.order_type,
            'silkscreen_prod_rate_yellow': self.silkscreen_prod_rate_yellow,
            'silkscreen_prod_rate_red': self.silkscreen_prod_rate_red,
            'spi_prod_rate_yellow': self.spi_prod_rate_yellow,
            'spi_prod_rate_red': self.spi_prod_rate_red,
            'spi_fail_rate_yellow': self.spi_fail_rate_yellow,
            'spi_fail_rate_red': self.spi_fail_rate_red,
            'smt_prod_rate_yellow': self.smt_prod_rate_yellow,
            'smt_prod_rate_red': self.smt_prod_rate_red,
            'aoi_prod_rate_yellow': self.aoi_prod_rate_yellow,
            'aoi_prod_rate_red': self.aoi_prod_rate_red,
            'aoi_fail_rate_yellow': self.aoi_fail_rate_yellow,
            'aoi_fail_rate_red': self.aoi_fail_rate_red,
            'created_at': self.created_at.isoformat() if self.created_at else None,
            'updated_at': self.updated_at.isoformat() if self.updated_at else None
        }

# TimescaleDB 扩展创建函数
def create_hypertable():
    """创建 TimescaleDB 超表"""
    from sqlalchemy import text
    try:
        # 创建 TimescaleDB 扩展
        db.session.execute(text("CREATE EXTENSION IF NOT EXISTS timescaledb;"))
        
        # 将 energy_data 表转换为超表，按时间分区
        db.session.execute(text(
            "SELECT create_hypertable('energy_data', 'timestamp', "
            "if_not_exists => TRUE);"
        ))
        
        # 创建索引优化查询
        db.session.execute(text(
            "CREATE INDEX IF NOT EXISTS idx_energy_data_device_timestamp "
            "ON energy_data (device_id, timestamp DESC);"
        ))
        
        db.session.commit()
        print("TimescaleDB 超表创建成功")
    except Exception as e:
        print(f"创建超表时出错: {e}")
        db.session.rollback()
