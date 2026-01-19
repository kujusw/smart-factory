from flask import jsonify, request
from app.api import bp
from app.models import Device, EnergyData, MQTTUser, DeviceAssociation, Location, ProdData, SMTLine
from app import db
from datetime import datetime, timedelta
import json
import bcrypt
import logging
from app.api.response_helper import success, error
from app.api import error_codes
from sqlalchemy import func, text, case

logger = logging.getLogger(__name__)


def generate_bcrypt_hash(password):
    password_bytes = password.encode('utf-8')  # 将密码编码为bytes
    salt = bcrypt.gensalt()  # 生成salt
    hashed_password = bcrypt.hashpw(password_bytes, salt)  # 生成哈希
    return hashed_password.decode('utf-8')  # 将哈希值编码为UTF-8字符串


@bp.route('/v1/create_mqtt_user', methods=['POST'])
def create_mqtt_user():
    data = request.get_json()
    username = data.get('username')
    password = data.get('password')

    if not username or not password:
        return error(error_codes.ERR_PARAMETERS_INVALID, 'Username and password are required')

    # 添加重复性检查
    existing_user = MQTTUser.query.filter_by(username=username).first()
    if existing_user:
        return error(error_codes.ERR_USER_ALREADY_EXIST, f'Username {username} already exists')

    try:
        password_hash = generate_bcrypt_hash(password)
        mqtt_user = MQTTUser(
            username=username, 
            password_hash=password_hash, 
            salt=''
        )
        db.session.add(mqtt_user)
        db.session.commit()
        return success({'user_id': mqtt_user.id}, 'MQTT User created successfully')
        
    except IntegrityError as e:
        # 处理其他可能的唯一性约束异常
        db.session.rollback()  # 重要！回滚事务
        return error(error_codes.ERR_DATABASE, f'Database integrity error: {str(e.orig)}')
    except Exception as e:
        db.session.rollback()
        return error(error_codes.ERR_UNKNOWN, str(e))


@bp.route('/v1/locations', methods=['POST'])
def create_location():
    """创建位置"""
    data = request.get_json() or {}

    name = data.get('name')
    building = data.get('building')
    tenant = data.get('tenant')
    area = data.get('area')

    # 参数校验
    if not name or not isinstance(name, str) or not name.strip():
        return error(error_codes.ERR_PARAMETERS_INVALID, 'name 是必填且需为非空字符串')

    # 名称唯一性校验
    exists = Location.query.filter_by(name=name.strip()).first()
    if exists:
        return error(error_codes.ERR_LOCATION_ALREADY_EXIST, f'位置名称已存在: {name}')

    try:
        location = Location(
            name=name.strip(),
            building=building.strip() if isinstance(building, str) and building else None,
            tenant=tenant.strip() if isinstance(tenant, str) and tenant else None,
            area=int(area) if isinstance(area, (int, str)) and str(area).isdigit() else None
        )
        db.session.add(location)
        db.session.commit()

        return success(location.to_dict(), '位置创建成功')
    except Exception as e:
        db.session.rollback()
        return error(error_codes.ERR_UNKNOWN, str(e))

@bp.route('/v1/locations/<int:location_id>', methods=['GET'])
def get_location_by_id(location_id):
    """查询单个位置"""
    location = Location.query.filter_by(id=location_id).first()
    if not location:
        return error(error_codes.ERR_RESOURCE_NOT_FOUND, '位置不存在')
    
    return success(location.to_dict())

@bp.route('/v1/locations', methods=['GET'])
def get_locations():
    """查询所有位置"""
    try:
        # 获取查询参数
        page = request.args.get('page', 1, type=int)
        per_page = request.args.get('per_page', 50, type=int)
        order_by = request.args.get('order_by', 'id', type=str)
        sort = request.args.get('sort', 'asc', type=str)
        
        # 参数验证
        if page < 1:
            page = 1
        if per_page < 1 or per_page > 100:
            per_page = 50
        
        # 允许的排序字段
        allowed_order_fields = ['id', 'name', 'building', 'tenant', 'area']
        if order_by not in allowed_order_fields:
            order_by = 'id'
        
        # 排序方向
        if sort not in ['asc', 'desc']:
            sort = 'asc'
        
        # 构建查询
        query = Location.query
        
        # 添加排序
        order_column = getattr(Location, order_by)
        if sort == 'desc':
            query = query.order_by(order_column.desc())
        else:
            query = query.order_by(order_column.asc())
        
        # 执行分页查询
        pagination = query.paginate(
            page=page,
            per_page=per_page,
            error_out=False
        )
        
        locations = pagination.items
        
        # 构建结果
        result = [location.to_dict() for location in locations]
        
        # 返回分页信息
        return success({
            'locations': result,
            'pagination': {
                'page': pagination.page,
                'per_page': pagination.per_page,
                'total': pagination.total,
                'pages': pagination.pages,
                'has_next': pagination.has_next,
                'has_prev': pagination.has_prev,
                'next_num': pagination.next_num,
                'prev_num': pagination.prev_num
            }
        })
        
    except Exception as e:
        return error(error_codes.ERR_UNKNOWN, str(e))

@bp.route('/v1/locations/all', methods=['GET'])
def get_all_locations():
    """查询所有位置"""
    try:
        # 获取查询参数
        order_by = request.args.get('order_by', 'id', type=str)
        sort = request.args.get('sort', 'asc', type=str)
        
        # 允许的排序字段
        allowed_order_fields = ['id', 'name', 'building', 'tenant', 'area']
        if order_by not in allowed_order_fields:
            order_by = 'id'
        
        # 排序方向
        if sort not in ['asc', 'desc']:
            sort = 'asc'
        
        # 构建查询
        query = Location.query
        
        # 添加排序
        order_column = getattr(Location, order_by)
        if sort == 'desc':
            query = query.order_by(order_column.desc())
        else:
            query = query.order_by(order_column.asc())
        
        # 执行查询
        locations = query.all()
        
        # 构建结果
        result = [location.to_dict() for location in locations]
        
        # 返回结果
        return success({
            'locations': result,
            'total': len(result)
        })
        
    except Exception as e:
        return error(error_codes.ERR_UNKNOWN, str(e))

@bp.route('/v1/locations/<int:location_id>', methods=['PUT'])
def update_location(location_id):
    """修改位置"""
    location = Location.query.filter_by(id=location_id).first()
    if not location:
        return error(error_codes.ERR_RESOURCE_NOT_FOUND, '位置不存在')
    
    data = request.get_json()
    if not data:
        return error(error_codes.ERR_PARAMETERS_INVALID, '请求体不能为空')
    
    try:
        # 更新位置信息
        if 'name' in data:
            new_name = data['name']
            if not isinstance(new_name, str) or not new_name.strip():
                return error(error_codes.ERR_PARAMETERS_INVALID, 'name 必须是非空字符串')
            
            # 检查名称唯一性（排除当前记录）
            exists = Location.query.filter(
                Location.name == new_name.strip(),
                Location.id != location_id
            ).first()
            if exists:
                return error(error_codes.ERR_LOCATION_ALREADY_EXIST, f'位置名称已存在: {new_name}')
            
            location.name = new_name.strip()
        
        if 'building' in data:
            building = data['building']
            location.building = building.strip() if isinstance(building, str) and building else None
        
        if 'tenant' in data:
            tenant = data['tenant']
            location.tenant = tenant.strip() if isinstance(tenant, str) and tenant else None
        
        if 'area' in data:
            area = data['area']
            location.area = int(area) if isinstance(area, (int, str)) and str(area).isdigit() else None
        
        db.session.commit()
        
        return success(location.to_dict(), '位置信息更新成功')
        
    except Exception as e:
        db.session.rollback()
        return error(error_codes.ERR_UNKNOWN, str(e))

@bp.route('/v1/locations/<int:location_id>', methods=['DELETE'])
def delete_location(location_id):
    """删除位置"""
    location = Location.query.filter_by(id=location_id).first()
    if not location:
        return error(error_codes.ERR_RESOURCE_NOT_FOUND, '位置不存在')
    
    try:
        # 检查是否有设备使用该位置
        devices_count = Device.query.filter_by(location_id=location_id).count()
        if devices_count > 0:
            return error(error_codes.ERR_RESOURCE_IN_USE, f'无法删除位置，还有 {devices_count} 个设备正在使用该位置')
        
        # 删除位置
        db.session.delete(location)
        db.session.commit()
        
        return success(None, f'位置 {location.name} 删除成功')
        
    except Exception as e:
        db.session.rollback()
        return error(error_codes.ERR_UNKNOWN, str(e))


@bp.route('/v1/devices', methods=['POST'])
def create_virtual_device():
    """创建虚拟设备"""
    data = request.get_json()
    
    # 获取请求参数
    device_name = data.get('device_name')
    location_id = data.get('location_id')
    warning_yellow_threshold = data.get('warning_yellow_threshold')
    warning_red_threshold = data.get('warning_red_threshold')
    associated_device_ids = data.get('associated_device_ids', [])
    
    # 参数验证
    if not device_name:
        return error(error_codes.ERR_PARAMETERS_INVALID, '设备名称是必填的')
    
    if not associated_device_ids:
        return error(error_codes.ERR_PARAMETERS_INVALID, '关联的真实设备ID列表是必填的')
    
    # 验证警告阈值
    if warning_yellow_threshold is not None and warning_red_threshold is not None:
        if warning_yellow_threshold >= warning_red_threshold:
            return error(error_codes.ERR_PARAMETER_VALUE_INVALID, '黄色警告阈值必须小于红色警告阈值')
    
    try:
        # 检查真实设备是否存在且不是虚拟设备
        real_devices = Device.query.filter(
            Device.id.in_(associated_device_ids),
            (Device.device_type != "virtual") | (Device.device_type.is_(None))
        ).all()
        if len(real_devices) != len(associated_device_ids):
            missing_ids = set(associated_device_ids) - {device.id for device in real_devices}
            return error(error_codes.ERR_RESOURCE_NOT_FOUND, f'以下设备不存在或不是真实设备: {", ".join(missing_ids)}')
        
        # 创建虚拟设备
        virtual_device = Device(
            id=f"virtual_{datetime.utcnow().strftime('%Y%m%d%H%M%S')}",
            device_name=device_name,
            device_type="virtual",
            location_id=location_id if location_id else None,
            device_status=1,
            warning_yellow_threshold=warning_yellow_threshold,
            warning_red_threshold=warning_red_threshold
        )
        db.session.add(virtual_device)
        db.session.flush()  # 获取虚拟设备ID
        
        # 创建设备关联
        for real_device_id in associated_device_ids:
            association = DeviceAssociation(
                virtual_device_id=virtual_device.id,
                real_device_id=real_device_id
            )
            db.session.add(association)
        
        db.session.commit()
        
        # 返回虚拟设备信息
        virtual_device_dict = virtual_device.to_dict()
        virtual_device_dict['associated_devices'] = [device.to_dict() for device in real_devices]
        
        return success(virtual_device_dict, '虚拟设备创建成功')
        
    except Exception as e:
        db.session.rollback()
        return error(error_codes.ERR_UNKNOWN, str(e))
        

def enrich_device_with_associations(device):
    """为设备添加关联信息（如果是虚拟设备）"""
    device_dict = device.to_dict()
    
    # 如果是虚拟设备，添加关联的真实设备信息
    if device.device_type == "virtual":
        # 使用 JOIN 查询一次性获取所有关联的真实设备
        associated_devices = db.session.query(Device).join(
            DeviceAssociation, Device.id == DeviceAssociation.real_device_id
        ).filter(
            DeviceAssociation.virtual_device_id == device.id
        ).all()
        
        device_dict['associated_devices'] = [dev.to_dict() for dev in associated_devices]
        device_dict['associated_device_count'] = len(associated_devices)
    
    return device_dict

# 获取所有设备（无分页）
@bp.route('/v1/devices/all', methods=['GET'])
def get_devices():
    """获取所有设备"""
    devices = Device.query.all()
    
    # 批量获取所有虚拟设备的关联信息，减少数据库查询次数
    virtual_devices = [d for d in devices if d.device_type == "virtual"]
    virtual_device_ids = [d.id for d in virtual_devices]
    
    # 一次性查询所有虚拟设备的关联关系
    associations_map = {}
    if virtual_device_ids:
        associations = db.session.query(DeviceAssociation, Device).join(
            Device, Device.id == DeviceAssociation.real_device_id
        ).filter(
            DeviceAssociation.virtual_device_id.in_(virtual_device_ids)
        ).all()
        
        # 构建关联映射
        for association, real_device in associations:
            virtual_id = association.virtual_device_id
            if virtual_id not in associations_map:
                associations_map[virtual_id] = []
            associations_map[virtual_id].append(real_device.to_dict())
    
    # 构建结果
    result = []
    for device in devices:
        device_dict = device.to_dict()
        
        # 如果是虚拟设备，添加关联信息
        if device.device_type == "virtual":
            device_dict['associated_devices'] = associations_map.get(device.id, [])
            device_dict['associated_device_count'] = len(associations_map.get(device.id, []))
        
        result.append(device_dict)
    
    return success(result)

# 分页查询设备
@bp.route('/v1/devices', methods=['GET'])
def get_devices_paginated():
    """分页查询设备信息"""
    # 获取查询参数
    page = request.args.get('page', 1, type=int)
    per_page = request.args.get('per_page', 30, type=int)
    order_by = request.args.get('order_by', 'id', type=str)
    sort = request.args.get('sort', 'asc', type=str)
    
    # 参数验证
    if page < 1:
        page = 1
    if per_page < 1 or per_page > 100:  # 限制每页最大100条
        per_page = 30
    
    # 允许的排序字段
    allowed_order_fields = ['id', 'device_name', 'location_id', 'device_type', 'created_at', 'updated_at']
    if order_by not in allowed_order_fields:
        order_by = 'id'
    
    # 排序方向
    if sort not in ['asc', 'desc']:
        sort = 'asc'
    
    try:
        # 构建查询
        query = Device.query
        
        # 添加排序
        order_column = getattr(Device, order_by)
        if sort == 'desc':
            query = query.order_by(order_column.desc())
        else:
            query = query.order_by(order_column.asc())
        
        # 执行分页查询
        pagination = query.paginate(
            page=page,
            per_page=per_page,
            error_out=False
        )
        
        devices = pagination.items
        
        # 批量获取虚拟设备的关联信息
        virtual_devices = [d for d in devices if d.device_type == "virtual"]
        virtual_device_ids = [d.id for d in virtual_devices]
        
        associations_map = {}
        if virtual_device_ids:
            associations = db.session.query(DeviceAssociation, Device).join(
                Device, Device.id == DeviceAssociation.real_device_id
            ).filter(
                DeviceAssociation.virtual_device_id.in_(virtual_device_ids)
            ).all()
            
            # 构建关联映射
            for association, real_device in associations:
                virtual_id = association.virtual_device_id
                if virtual_id not in associations_map:
                    associations_map[virtual_id] = []
                associations_map[virtual_id].append(real_device.to_dict())
        
        # 构建结果
        result = []
        for device in devices:
            device_dict = device.to_dict()
            
            # 如果是虚拟设备，添加关联信息
            if device.device_type == "virtual":
                device_dict['associated_devices'] = associations_map.get(device.id, [])
                device_dict['associated_device_count'] = len(associations_map.get(device.id, []))
            
            result.append(device_dict)
        
        # 返回分页信息
        return success({
            'devices': result,
            'pagination': {
                'page': pagination.page,
                'per_page': pagination.per_page,
                'total': pagination.total,
                'pages': pagination.pages,
                'has_next': pagination.has_next,
                'has_prev': pagination.has_prev,
                'next_num': pagination.next_num,
                'prev_num': pagination.prev_num
            }
        })
        
    except Exception as e:
        return error(error_codes.ERR_UNKNOWN, str(e))

@bp.route('/v1/devices/by_location', methods=['GET'])
def get_devices_by_location():
    """通过位置查询设备"""
    try:
        # 获取查询参数
        location_id = request.args.get('location_id', type=int)
        page = request.args.get('page', 1, type=int)
        per_page = request.args.get('per_page', 30, type=int)
        order_by = request.args.get('order_by', 'id', type=str)
        sort = request.args.get('sort', 'asc', type=str)
        device_type = request.args.get('device_type', type=str)  # 可选：按设备类型过滤
        print(f"location_id: {location_id}")
        print(f"page: {page}")
        print(f"per_page: {per_page}")
        print(f"order_by: {order_by}")
        print(f"sort: {sort}")
        print(f"device_type: {device_type}")
        
        # 首先检查位置是否存在
        location = Location.query.filter_by(id=location_id).first()
        if not location:
            return error(error_codes.ERR_RESOURCE_NOT_FOUND, '位置不存在')
        
        # 参数验证
        if page < 1:
            page = 1
        if per_page < 1 or per_page > 100:
            per_page = 30
        
        # 允许的排序字段
        allowed_order_fields = ['id', 'device_name', 'device_type', 'device_status', 'created_at', 'updated_at', 'last_seen']
        if order_by not in allowed_order_fields:
            order_by = 'id'
        
        # 排序方向
        if sort not in ['asc', 'desc']:
            sort = 'asc'
        
        # 构建查询
        query = Device.query.filter_by(location_id=location_id)
        
        # 按设备类型过滤
        if device_type:
            query = query.filter(Device.device_type == device_type)
        
        # 添加排序
        order_column = getattr(Device, order_by)
        if sort == 'desc':
            query = query.order_by(order_column.desc())
        else:
            query = query.order_by(order_column.asc())
        
        # 执行分页查询
        pagination = query.paginate(
            page=page,
            per_page=per_page,
            error_out=False
        )
        
        devices = pagination.items
        
        # 批量获取虚拟设备的关联信息
        virtual_devices = [d for d in devices if d.device_type == "virtual"]
        virtual_device_ids = [d.id for d in virtual_devices]
        
        associations_map = {}
        if virtual_device_ids:
            associations = db.session.query(DeviceAssociation, Device).join(
                Device, Device.id == DeviceAssociation.real_device_id
            ).filter(
                DeviceAssociation.virtual_device_id.in_(virtual_device_ids)
            ).all()
            
            # 构建关联映射
            for association, real_device in associations:
                virtual_id = association.virtual_device_id
                if virtual_id not in associations_map:
                    associations_map[virtual_id] = []
                associations_map[virtual_id].append(real_device.to_dict())
        
        # 构建结果
        result = []
        for device in devices:
            device_dict = device.to_dict()
            
            # 如果是虚拟设备，添加关联信息
            if device.device_type == "virtual":
                device_dict['associated_devices'] = associations_map.get(device.id, [])
                device_dict['associated_device_count'] = len(associations_map.get(device.id, []))
            
            result.append(device_dict)
        
        # 返回结果
        return success({
            'location': location.to_dict(),
            'devices': result,
            'pagination': {
                'page': pagination.page,
                'per_page': pagination.per_page,
                'total': pagination.total,
                'pages': pagination.pages,
                'has_next': pagination.has_next,
                'has_prev': pagination.has_prev,
                'next_num': pagination.next_num,
                'prev_num': pagination.prev_num
            }
        })
        
    except Exception as e:
        return error(error_codes.ERR_UNKNOWN, str(e))

@bp.route('/v1/devices/<id>', methods=['GET'])
def get_device_by_id(id):
    """获取特定设备信息"""
    print(f"获取设备信息: {id}")
    device = Device.query.filter_by(id=id).first()
    if not device:
        return error(error_codes.ERR_RESOURCE_NOT_FOUND, 'Device not found')
    
    return success(enrich_device_with_associations(device))

@bp.route('/v1/devices/<id>', methods=['PUT'])
def update_device(id):
    """修改设备信息"""
    print(f"修改设备信息: {id}")
    device = Device.query.filter_by(id=id).first()
    if not device:
        return error(error_codes.ERR_RESOURCE_NOT_FOUND, 'Device not found')
    
    data = request.get_json()
    if not data:
        return error(error_codes.ERR_PARAMETERS_INVALID, 'Request body is required')
    
    try:
        # 更新基本设备信息
        if 'device_name' in data:
            device.device_name = data['device_name']
        
        if 'location_id' in data:
            device.location_id = data['location_id']
        
        if 'warning_yellow_threshold' in data:
            device.warning_yellow_threshold = data['warning_yellow_threshold']
        
        if 'warning_red_threshold' in data:
            device.warning_red_threshold = data['warning_red_threshold']
        
        # 验证警告阈值
        if device.warning_yellow_threshold is not None and device.warning_red_threshold is not None:
            if device.warning_yellow_threshold >= device.warning_red_threshold:
                return error(error_codes.ERR_PARAMETER_VALUE_INVALID, '黄色警告阈值必须小于红色警告阈值')
        
        # 如果是虚拟设备，处理关联设备
        if device.device_type == "virtual" and 'associated_device_ids' in data:
            associated_device_ids = data['associated_device_ids']
            
            # 验证关联设备是否存在且不是虚拟设备
            if associated_device_ids:
                real_devices = Device.query.filter(
                    Device.id.in_(associated_device_ids),
                    (Device.device_type != "virtual") | (Device.device_type.is_(None))
                ).all()
                
                if len(real_devices) != len(associated_device_ids):
                    missing_ids = set(associated_device_ids) - {device.id for device in real_devices}
                    return error(error_codes.ERR_RESOURCE_NOT_FOUND, f'以下设备不存在或不是真实设备: {", ".join(missing_ids)}')
            
            # 删除现有关联
            DeviceAssociation.query.filter_by(virtual_device_id=device.id).delete()
            
            # 创建新关联
            for real_device_id in associated_device_ids:
                association = DeviceAssociation(
                    virtual_device_id=device.id,
                    real_device_id=real_device_id
                )
                db.session.add(association)
        
        # 更新设备状态
        device.updated_at = datetime.utcnow()
        
        db.session.commit()
        
        # 返回更新后的设备信息
        return success(enrich_device_with_associations(device), '设备信息更新成功')
        
    except Exception as e:
        db.session.rollback()
        return error(error_codes.ERR_UNKNOWN, str(e))

@bp.route('/v1/devices/<id>', methods=['DELETE'])
def delete_device(id):
    """删除设备"""
    print(f"删除设备: {id}")
    device = Device.query.filter_by(id=id).first()
    if not device:
        return error(error_codes.ERR_RESOURCE_NOT_FOUND, 'Device not found')
    
    try:
        # 如果是虚拟设备，先删除关联关系
        if device.device_type == "virtual":
            # 删除虚拟设备的所有关联关系
            DeviceAssociation.query.filter_by(virtual_device_id=device.id).delete()
            print(f"已删除虚拟设备 {id} 的所有关联关系")
        
        # 删除设备
        db.session.delete(device)
        db.session.commit()
        
        return success(None, f'设备 {id} 删除成功')
        
    except Exception as e:
        db.session.rollback()
        return error(error_codes.ERR_UNKNOWN, str(e))

@bp.route('/v1/devices/statistics', methods=['GET'])
def get_device_statistics():
    """获取设备统计信息"""
    try:
        from sqlalchemy import text
        
        # 调用数据库函数获取统计信息
        result = db.session.execute(text("SELECT * FROM get_device_stats()")).fetchone()
        
        # 构建统计结果
        statistics = {
            "overview": {
                "total_devices": result.total_devices,
                "physical_devices": result.physical_devices,
                "virtual_devices": result.virtual_devices,
                "online_devices": result.online_devices,
                "offline_devices": result.offline_devices
            },
            "generated_at": datetime.utcnow().isoformat()
        }
        
        return success(statistics)
        
    except Exception as e:
        return error(error_codes.ERR_UNKNOWN, str(e))


@bp.route('/v1/energy/<id>', methods=['GET'])
def get_device_latest_energy(id):
    """获取设备最新能源信息"""
    device = Device.query.filter_by(id=id).first()
    if not device:
        return error(error_codes.ERR_RESOURCE_NOT_FOUND, 'Device not found')
    
    try:
        # 如果是虚拟设备，汇总关联的物理设备
        if device.device_type == 'virtual':
            return get_virtual_device_latest_energy(device)
        else:
            return get_physical_device_latest_energy(device)
            
    except Exception as e:
        return error(error_codes.ERR_UNKNOWN, str(e))

def get_30day_power_stats(device_id):
    """获取设备过去30天的功率统计"""
    try:
        from datetime import datetime, timedelta
        from sqlalchemy import func
        
        # 计算30天前的时间
        thirty_days_ago = datetime.utcnow() - timedelta(days=30)
        
        # 查询过去30天的功率数据统计
        stats = db.session.query(
            func.sum(EnergyData.total_power).label('total_power_30d')
        ).filter(
            EnergyData.device_id == device_id,
            EnergyData.timestamp >= thirty_days_ago
        ).first()
        
        return {
            'total_power_30d': round(float(stats.total_power_30d or 0), 2)
        }
    except Exception as e:
        logger.error(f"获取30天功率统计失败: {e}")
        return {
            'total_power_30d': 0
        }

def get_virtual_device_30day_power_stats(virtual_device_id):
    """获取虚拟设备过去30天的功率统计（汇总关联的物理设备）"""
    try:
        from datetime import datetime, timedelta
        from sqlalchemy import func
        
        # 计算30天前的时间
        thirty_days_ago = datetime.utcnow() - timedelta(days=30)
        
        # 获取关联的物理设备
        associations = DeviceAssociation.query.filter_by(virtual_device_id=virtual_device_id).all()
        if not associations:
            return {
                'total_power_30d': 0
            }
        
        associated_device_ids = [assoc.real_device_id for assoc in associations]
        
        # 查询过去30天所有关联设备的功率数据统计
        stats = db.session.query(
            func.sum(EnergyData.total_power).label('total_power_30d')
        ).filter(
            EnergyData.device_id.in_(associated_device_ids),
            EnergyData.timestamp >= thirty_days_ago
        ).first()
        
        return {
            'total_power_30d': round(float(stats.total_power_30d or 0), 2)
        }
    except Exception as e:
        logger.error(f"获取虚拟设备30天功率统计失败: {e}")
        return {
            'total_power_30d': 0
        }

def get_physical_device_latest_energy(device):
    """获取物理设备最新能源信息"""
    try:
        # 获取最新的能源数据
        latest_data = EnergyData.query.filter_by(device_id=device.id)\
            .order_by(EnergyData.timestamp.desc()).first()
        
        if not latest_data:
            return success({
                'data': None,
                'message': 'No energy data found'
            })
        
        # 获取30天功率统计
        power_stats_30d = get_30day_power_stats(device.id)
        total_power_30d = power_stats_30d.get('total_power_30d', 0)
        
        # 构建响应数据
        energy_data = {
            'timestamp': latest_data.timestamp.isoformat(),
            'current': latest_data.current,
            'total_current': latest_data.total_current,
            'power': latest_data.power,
            'total_power': latest_data.total_power,
            'voltage': latest_data.voltage,
            'power_factor': latest_data.power_factor,
            'energy': latest_data.energy,
            'total_power_30d': total_power_30d
        }
        
        # 检查功率警告阈值（基于30天统计）
        warnings = check_power_warnings_with_30d_stats(device, latest_data, total_power_30d)
        if warnings:
            energy_data['warnings'] = warnings
        
        return success(energy_data)
        
    except Exception as e:
        return error(error_codes.ERR_UNKNOWN, str(e))

def get_virtual_device_latest_energy(device):
    """获取虚拟设备最新能源信息（汇总关联的物理设备）"""
    try:
        # 获取关联的物理设备
        associations = DeviceAssociation.query.filter_by(virtual_device_id=device.id).all()
        if not associations:
            return success({
                'data': None,
                'message': 'No associated devices found'
            })
        
        associated_device_ids = [assoc.real_device_id for assoc in associations]
        associated_devices = Device.query.filter(Device.id.in_(associated_device_ids)).all()
        
        # 获取所有关联设备的最新数据
        from sqlalchemy import func
        latest_data_query = db.session.query(
            EnergyData.device_id,
            func.max(EnergyData.timestamp).label('latest_timestamp')
        ).filter(EnergyData.device_id.in_(associated_device_ids))\
         .group_by(EnergyData.device_id).all()
        
        if not latest_data_query:
            return success({
                'data': None,
                'message': 'No energy data found for associated devices'
            })
        
        # 获取每个设备的最新数据详情
        device_energy_data = []
        total_current = 0
        total_power = 0
        total_energy = 0
        latest_timestamp = None
        
        for device_id, latest_timestamp in latest_data_query:
            latest_record = EnergyData.query.filter_by(device_id=device_id)\
                .filter(EnergyData.timestamp == latest_timestamp).first()
            
            if latest_record:
                # 找到对应的设备信息
                device_info = None
                for dev in associated_devices:
                    if dev.id == device_id:
                        device_info = dev
                        break
                
                if device_info:
                    device_energy = {
                        'device_id': device_id,
                        'device_name': device_info.device_name,
                        'device_type': device_info.device_type,
                        'timestamp': latest_record.timestamp.isoformat(),
                        'current': latest_record.current,
                        'total_current': latest_record.total_current,
                        'power': latest_record.power,
                        'total_power': latest_record.total_power,
                        'voltage': latest_record.voltage,
                        'power_factor': latest_record.power_factor,
                        'energy': latest_record.energy
                    }
                    device_energy_data.append(device_energy)
                    
                    # 累加汇总数据
                    if latest_record.total_current is not None:
                        total_current += latest_record.total_current
                    if latest_record.total_power is not None:
                        total_power += latest_record.total_power
                    if latest_record.energy is not None:
                        total_energy += latest_record.energy
                    
                    # 记录最新的时间戳
                    if latest_timestamp is None or latest_record.timestamp > latest_timestamp:
                        latest_timestamp = latest_record.timestamp
        
        # 获取30天功率统计
        power_stats_30d = get_virtual_device_30day_power_stats(device.id)
        total_power_30d = power_stats_30d.get('total_power_30d', 0)
        
        # 构建汇总的能源信息
        aggregated_energy = {
            'timestamp': latest_timestamp.isoformat() if latest_timestamp else None,
            'current': None,  # 虚拟设备不提供单相电流
            'total_current': round(total_current, 2) if total_current > 0 else None,
            'power': None,  # 虚拟设备不提供单相功率
            'total_power': round(total_power, 2) if total_power > 0 else None,
            'voltage': 220.0,  # 默认电压
            'power_factor': None,  # 虚拟设备不提供功率因数
            'energy': round(total_energy, 2) if total_energy > 0 else None,
            'total_power_30d': total_power_30d
        }
        
        # 检查功率警告阈值（基于30天统计）
        warnings = check_power_warnings_with_30d_stats(device, aggregated_energy, total_power_30d)
        if warnings:
            aggregated_energy['warnings'] = warnings
        
        return success({
            'data': aggregated_energy
        })
        
    except Exception as e:
        return error(error_codes.ERR_UNKNOWN, str(e))

def check_power_warnings_with_30d_stats(device, energy_data, total_power_30d):
    """基于30天统计检查功率警告阈值"""
    warnings = []
    
    try:
        # 检查30天总功率的阈值（红色优先，只发出最高级别的警告）
        if device.warning_red_threshold and total_power_30d > device.warning_red_threshold:
            # 超过红色阈值，只发红色警告
            warnings.append({
                'type': 'power_red_warning_30d',
                'level': 'red',
                'message': f'过去30天总功率 {total_power_30d}W 超过红色阈值 {device.warning_red_threshold}W',
                'current_value': total_power_30d,
                'threshold': device.warning_red_threshold,
                'period': '30天'
            })
        elif device.warning_yellow_threshold and total_power_30d > device.warning_yellow_threshold:
            # 只超过黄色阈值，发黄色警告
            warnings.append({
                'type': 'power_yellow_warning_30d',
                'level': 'yellow',
                'message': f'过去30天总功率 {total_power_30d}W 超过黄色阈值 {device.warning_yellow_threshold}W',
                'current_value': total_power_30d,
                'threshold': device.warning_yellow_threshold,
                'period': '30天'
            })
        
    except Exception as e:
        logger.error(f"检查功率警告阈值失败: {e}")
    
    return warnings

def check_power_warnings(device, energy_data):
    """检查功率警告阈值"""
    warnings = []
    
    # 获取设备的警告阈值设置
    yellow_threshold = device.warning_yellow_threshold
    red_threshold = device.warning_red_threshold
    
    # 如果没有设置阈值，则不检查警告
    if yellow_threshold is None and red_threshold is None:
        return warnings
    
    # 获取当前功率值（优先使用total_power，如果没有则使用power）
    # 处理不同的数据类型：EnergyData对象或字典
    if hasattr(energy_data, 'total_power'):
        # EnergyData对象
        current_power = energy_data.total_power or energy_data.power
    else:
        # 字典
        current_power = energy_data.get('total_power') or energy_data.get('power')
    
    if current_power is None:
        return warnings
    
    # 检查红色警告阈值（最高优先级）
    if red_threshold is not None and current_power >= red_threshold:
        warnings.append({
            'type': 'red',
            'level': 'critical',
            'message': f'功率超出红色警告阈值！当前功率: {current_power}W，阈值: {red_threshold}W',
            'current_value': current_power,
            'threshold': red_threshold,
            'exceeded_by': round(current_power - red_threshold, 2)
        })
    # 检查黄色警告阈值
    elif yellow_threshold is not None and current_power >= yellow_threshold:
        warnings.append({
            'type': 'yellow',
            'level': 'warning',
            'message': f'功率超出黄色警告阈值！当前功率: {current_power}W，阈值: {yellow_threshold}W',
            'current_value': current_power,
            'threshold': yellow_threshold,
            'exceeded_by': round(current_power - yellow_threshold, 2)
        })
    
    return warnings


# 能源功率曲线接口
@bp.route('/v1/energy/curve', methods=['POST'])
def get_device_power_curve():
    """按天/周/月/年返回功率曲线（支持虚拟设备聚合）

    请求JSON:
    - device_id: 设备ID (必填)
    - period: day|week|month|year (必填)
    - start: ISO时间 (可选)
    - end: ISO时间 (可选)

    响应:
    {
      device_id, period, bucket, start, end,
      points: [{ timestamp, power }]
    }
    """
    try:
        body = request.get_json() or {}

        device_id = body.get('device_id')
        period = (body.get('period') or 'day').lower()
        start_str = body.get('start')
        end_str = body.get('end')

        if not device_id:
            return error(error_codes.ERR_PARAMETERS_INVALID, 'device_id 为必填')
        if period not in ['day', 'week', 'month', 'year']:
            return error(error_codes.ERR_PARAMETER_VALUE_INVALID, 'period 仅支持 day|week|month|year')

        # 校验设备
        device = Device.query.filter_by(id=device_id).first()
        if not device:
            return error(error_codes.ERR_RESOURCE_NOT_FOUND, 'Device not found')

        # 解析时间范围
        now = datetime.utcnow()
        if end_str:
            try:
                end_time = datetime.fromisoformat(end_str)
            except Exception:
                return error(error_codes.ERR_PARAMETER_VALUE_INVALID, 'end 不是有效的ISO时间')
        else:
            end_time = now

        if start_str:
            try:
                start_time = datetime.fromisoformat(start_str)
            except Exception:
                return error(error_codes.ERR_PARAMETER_VALUE_INVALID, 'start 不是有效的ISO时间')
        else:
            if period == 'day':
                start_time = end_time - timedelta(days=1)
            elif period == 'week':
                start_time = end_time - timedelta(weeks=1)
            elif period == 'month':
                start_time = end_time - timedelta(days=30)
            else:  # year
                start_time = end_time - timedelta(days=365)
        
        # 如果没有明确指定start和end，将end_time对齐到当前时间桶的开始
        # 这样可以确保返回完整的时间桶数量
        if not start_str and not end_str:
            if period == 'day':
                # 对齐到当前小时的开始
                end_time = end_time.replace(minute=0, second=0, microsecond=0)
                start_time = end_time - timedelta(days=1)
            elif period == 'week' or period == 'month':
                # 对齐到当天的开始
                end_time = end_time.replace(hour=0, minute=0, second=0, microsecond=0)
                if period == 'week':
                    start_time = end_time - timedelta(weeks=1)
                else:
                    start_time = end_time - timedelta(days=30)
            else:  # year
                # 对齐到当月的开始
                end_time = end_time.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
                start_time = end_time - timedelta(days=365)

        # 按period映射聚合粒度
        # day -> hour, week -> day, month -> day, year -> month
        if period == 'day':
            bucket = 'hour'
            trunc_unit = 'hour'
        elif period == 'year':
            bucket = 'month'
            trunc_unit = 'month'
        else:
            bucket = 'day'
            trunc_unit = 'day'

        ts_bucket = func.date_trunc(trunc_unit, EnergyData.timestamp).label('ts')
        # 注意：功率曲线按瞬时功率统计，不能使用累计字段
        power_expr = EnergyData.power

        # 构建查询
        if device.device_type == 'virtual':
            # 找出关联的真实设备
            assoc_ids = [a.real_device_id for a in DeviceAssociation.query.filter_by(virtual_device_id=device.id).all()]
            if not assoc_ids:
                return success({
                    'device_id': device_id,
                    'period': period,
                    'bucket': bucket,
                    'start': start_time.isoformat(),
                    'end': end_time.isoformat(),
                    'points': []
                })

            # 先对每个真实设备在时间桶内求平均功率，再对设备求和
            ts_trunc = func.date_trunc(trunc_unit, EnergyData.timestamp)
            sub = db.session.query(
                ts_trunc.label('ts'),
                EnergyData.device_id.label('device_id'),
                func.avg(power_expr).label('avg_power')
            ).filter(
                EnergyData.device_id.in_(assoc_ids),
                EnergyData.timestamp >= start_time,
                EnergyData.timestamp < end_time
            ).group_by(
                ts_trunc,
                EnergyData.device_id
            ).subquery()

            q = db.session.query(
                sub.c.ts.label('ts'),
                func.sum(sub.c.avg_power).label('power')
            ).group_by(
                sub.c.ts
            ).order_by(
                sub.c.ts.asc()
            )
        else:
            q = db.session.query(
                ts_bucket,
                func.avg(power_expr).label('power')
            ).filter(
                EnergyData.device_id == device.id,
                EnergyData.timestamp >= start_time,
                EnergyData.timestamp < end_time
            ).group_by(ts_bucket).order_by(ts_bucket.asc())

        rows = q.all()

        points = [
            {
                'timestamp': (r.ts.isoformat() if hasattr(r, 'ts') else r[0].isoformat()),
                'power': float(r.power) if getattr(r, 'power', None) is not None else float(r[1])
            }
            for r in rows
            if (getattr(r, 'power', None) or (len(r) > 1 and r[1] is not None))
        ]

        return success({
            'device_id': device_id,
            'period': period,
            'bucket': bucket,
            'start': start_time.isoformat(),
            'end': end_time.isoformat(),
            'points': points
        })

    except Exception as e:
        return error(error_codes.ERR_UNKNOWN, str(e))


@bp.route('/v1/energy/curve', methods=['GET'])
def get_device_power_curve_get():
    """GET 版本：通过查询参数返回功率曲线

    参数:
    - device_id: 设备ID (必填)
    - period: day|week|month|year (必填)
    - start: ISO时间 (可选)
    - end: ISO时间 (可选)
    """
    try:
        device_id = request.args.get('device_id')
        period = (request.args.get('period') or 'day').lower()
        start_str = request.args.get('start')
        end_str = request.args.get('end')

        if not device_id:
            return error(error_codes.ERR_PARAMETERS_INVALID, 'device_id 为必填')
        if period not in ['day', 'week', 'month', 'year']:
            return error(error_codes.ERR_PARAMETER_VALUE_INVALID, 'period 仅支持 day|week|month|year')

        device = Device.query.filter_by(id=device_id).first()
        if not device:
            return error(error_codes.ERR_RESOURCE_NOT_FOUND, 'Device not found')

        now = datetime.utcnow()
        end_time = datetime.fromisoformat(end_str) if end_str else now
        if start_str:
            try:
                start_time = datetime.fromisoformat(start_str)
            except Exception:
                return error(error_codes.ERR_PARAMETER_VALUE_INVALID, 'start 不是有效的ISO时间')
        else:
            if period == 'day':
                start_time = end_time - timedelta(days=1)
            elif period == 'week':
                start_time = end_time - timedelta(weeks=1)
            elif period == 'month':
                start_time = end_time - timedelta(days=30)
            else:
                start_time = end_time - timedelta(days=365)
        
        # 如果没有明确指定start和end，将end_time对齐到当前时间桶的开始
        # 这样可以确保返回完整的时间桶数量
        if not start_str and not end_str:
            if period == 'day':
                # 对齐到当前小时的开始
                end_time = end_time.replace(minute=0, second=0, microsecond=0)
                start_time = end_time - timedelta(days=1)
            elif period == 'week' or period == 'month':
                # 对齐到当天的开始
                end_time = end_time.replace(hour=0, minute=0, second=0, microsecond=0)
                if period == 'week':
                    start_time = end_time - timedelta(weeks=1)
                else:
                    start_time = end_time - timedelta(days=30)
            else:  # year
                # 对齐到当月的开始
                end_time = end_time.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
                start_time = end_time - timedelta(days=365)

        if period == 'day':
            bucket = 'hour'
            trunc_unit = 'hour'
        elif period == 'year':
            bucket = 'month'
            trunc_unit = 'month'
        else:
            bucket = 'day'
            trunc_unit = 'day'

        ts_bucket = func.date_trunc(trunc_unit, EnergyData.timestamp).label('ts')
        power_expr = EnergyData.power

        if device.device_type == 'virtual':
            assoc_ids = [a.real_device_id for a in DeviceAssociation.query.filter_by(virtual_device_id=device.id).all()]
            if not assoc_ids:
                return success({
                    'device_id': device_id,
                    'period': period,
                    'bucket': bucket,
                    'start': start_time.isoformat(),
                    'end': end_time.isoformat(),
                    'points': []
                })

            ts_trunc = func.date_trunc(trunc_unit, EnergyData.timestamp)
            sub = db.session.query(
                ts_trunc.label('ts'),
                EnergyData.device_id.label('device_id'),
                func.avg(power_expr).label('avg_power')
            ).filter(
                EnergyData.device_id.in_(assoc_ids),
                EnergyData.timestamp >= start_time,
                EnergyData.timestamp < end_time
            ).group_by(
                ts_trunc,
                EnergyData.device_id
            ).subquery()

            q = db.session.query(
                sub.c.ts.label('ts'),
                func.sum(sub.c.avg_power).label('power')
            ).group_by(
                sub.c.ts
            ).order_by(
                sub.c.ts.asc()
            )
        else:
            q = db.session.query(
                ts_bucket,
                func.avg(power_expr).label('power')
            ).filter(
                EnergyData.device_id == device.id,
                EnergyData.timestamp >= start_time,
                EnergyData.timestamp < end_time
            ).group_by(ts_bucket).order_by(ts_bucket.asc())

        rows = q.all()
        points = [
            {
                'timestamp': (r.ts.isoformat() if hasattr(r, 'ts') else r[0].isoformat()),
                'power': float(r.power) if getattr(r, 'power', None) is not None else float(r[1])
            }
            for r in rows
            if (getattr(r, 'power', None) or (len(r) > 1 and r[1] is not None))
        ]

        return success({
            'device_id': device_id,
            'period': period,
            'bucket': bucket,
            'start': start_time.isoformat(),
            'end': end_time.isoformat(),
            'points': points
        })

    except Exception as e:
        return error(error_codes.ERR_UNKNOWN, str(e))
