from flask import render_template, jsonify, request
from app.main import bp
from app.models import Device, EnergyData
from app import db
from sqlalchemy import desc, func
from datetime import datetime, timedelta

@bp.route('/')
@bp.route('/dashboard')
def dashboard():
    """主仪表盘页面"""
    # 获取设备统计信息
    total_devices = Device.query.count()
    online_devices = Device.query.filter_by(device_status=1).count()
    
    # 获取最近的能源数据
    recent_data = db.session.query(
        Device.device_name,
        Device.dev_eui,
        EnergyData.total_current,
        EnergyData.total_power,
        EnergyData.timestamp
    ).join(EnergyData).order_by(desc(EnergyData.timestamp)).limit(10).all()
    
    return render_template('dashboard.html',
                         total_devices=total_devices,
                         online_devices=online_devices,
                         recent_data=recent_data)

@bp.route('/devices')
def devices():
    """设备管理页面"""
    devices = Device.query.all()
    return render_template('devices.html', devices=devices)

@bp.route('/device/<dev_eui>')
def device_detail(dev_eui):
    """设备详情页面"""
    device = Device.query.filter_by(dev_eui=dev_eui).first_or_404()
    
    # 获取最近24小时的数据
    since = datetime.utcnow() - timedelta(hours=24)
    energy_data = EnergyData.query.filter(
        EnergyData.device_id == device.id,
        EnergyData.timestamp >= since
    ).order_by(desc(EnergyData.timestamp)).limit(100).all()
    
    return render_template('device_detail.html', device=device, energy_data=energy_data)

@bp.route('/api/device_stats')
def device_stats():
    """设备统计API"""
    stats = {
        'total_devices': Device.query.count(),
        'online_devices': Device.query.filter_by(device_status=1).count(),
        'offline_devices': Device.query.filter_by(device_status=0).count()
    }
    return jsonify(stats)

@bp.route('/api/recent_data')
def recent_data():
    """最近数据API"""
    limit = request.args.get('limit', 50, type=int)
    
    # 获取最近的能源数据，包含设备信息
    data = db.session.query(
        Device.device_name,
        Device.dev_eui,
        EnergyData.total_current,
        EnergyData.total_power,
        EnergyData.voltage_a,
        EnergyData.voltage_b,
        EnergyData.voltage_c,
        EnergyData.timestamp
    ).join(EnergyData).order_by(desc(EnergyData.timestamp)).limit(limit).all()
    
    result = []
    for row in data:
        result.append({
            'device_name': row.device_name,
            'dev_eui': row.dev_eui,
            'total_current': row.total_current,
            'total_power': row.total_power,
            'voltage_a': row.voltage_a,
            'voltage_b': row.voltage_b,
            'voltage_c': row.voltage_c,
            'timestamp': row.timestamp.isoformat() if row.timestamp else None
        })
    
    return jsonify(result)

@bp.route('/api/device/<dev_eui>/data')
def device_data(dev_eui):
    """获取特定设备的数据"""
    device = Device.query.filter_by(dev_eui=dev_eui).first_or_404()
    
    # 获取时间范围参数
    hours = request.args.get('hours', 24, type=int)
    since = datetime.utcnow() - timedelta(hours=hours)
    
    energy_data = EnergyData.query.filter(
        EnergyData.device_id == device.id,
        EnergyData.timestamp >= since
    ).order_by(EnergyData.timestamp).all()
    
    return jsonify([data.to_dict() for data in energy_data])
