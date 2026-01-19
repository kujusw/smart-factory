from flask import jsonify, request
from app.api import bp
from app.models import Location, ProdData, SMTLine, SMTLineThreshold
from app import db
from datetime import datetime, timedelta
from sqlalchemy import text
import logging
from app.api.response_helper import success, error
from app.api import error_codes

logger = logging.getLogger(__name__)


# ==================== SMT线别管理API ====================

@bp.route('/v1/smt/lines/<string:line_name>', methods=['GET'])
def get_smt_line(line_name):
    """查询单个SMT线别详情"""
    try:
        smt_line = SMTLine.query.filter_by(name=line_name).first()
        if not smt_line:
            return error(error_codes.ERR_RESOURCE_NOT_FOUND, 'SMT线别不存在')
        
        line_data = smt_line.to_dict()
        thresholds = [t.to_dict() for t in smt_line.thresholds.order_by(SMTLineThreshold.order_type.asc()).all()]
        line_data['thresholds'] = thresholds
        
        return success(line_data, '查询成功')
        
    except Exception as e:
        return error(error_codes.ERR_UNKNOWN, str(e))

@bp.route('/v1/smt/lines/all', methods=['GET'])
def get_all_smt_lines():
    """查询所有SMT线别（不分页）"""
    try:
        lines = SMTLine.query.all()
        lines_data = []
        for line in lines:
            item = line.to_dict()
            thresholds = [t.to_dict() for t in line.thresholds.order_by(SMTLineThreshold.order_type.asc()).all()]
            item['thresholds'] = thresholds
            lines_data.append(item)
        
        return success({
            'lines': lines_data,
            'total': len(lines_data)
        }, '查询成功')
        
    except Exception as e:
        return error(error_codes.ERR_UNKNOWN, str(e))

"""单条阈值配置接口：支持通过 line_id 或 line_name 指定产线，并为一个 order_type 设置阈值。"""
@bp.route('/v1/smt/lines/thresholds', methods=['PUT'])
def upsert_single_threshold():
    try:
        data = request.get_json() or {}
        if not data:
            return error(error_codes.ERR_PARAMETERS_INVALID, '请求数据不能为空')

        line_id = data.get('line_id')
        line_name = data.get('line_name')
        line = None
        if line_id is not None:
            line = SMTLine.query.get(line_id)
        elif line_name:
            line = SMTLine.query.filter_by(name=line_name).first()
        if not line:
            return error(error_codes.ERR_RESOURCE_NOT_FOUND, '产线不存在')

        allowed_orders = {50, 100, 300, 500, 700}
        try:
            order_type = int(data.get('order_type'))
        except Exception:
            return error(error_codes.ERR_PARAMETER_VALUE_INVALID, 'order_type 无效，需为 50/100/300/500/700')
        if order_type not in allowed_orders:
            return error(error_codes.ERR_PARAMETER_VALUE_INVALID, 'order_type 仅支持 50/100/300/500/700')

        rec = SMTLineThreshold.query.filter_by(line_id=line.id, order_type=order_type).first()
        created = False
        if not rec:
            rec = SMTLineThreshold(line_id=line.id, order_type=order_type)
            db.session.add(rec)
            created = True

        fields = [
            'silkscreen_prod_rate_yellow', 'silkscreen_prod_rate_red',
            'spi_prod_rate_yellow', 'spi_prod_rate_red',
            'spi_fail_rate_yellow', 'spi_fail_rate_red',
            'smt_prod_rate_yellow', 'smt_prod_rate_red',
            'aoi_prod_rate_yellow', 'aoi_prod_rate_red',
            'aoi_fail_rate_yellow', 'aoi_fail_rate_red'
        ]
        updated_any = False
        for f in fields:
            if f in data:
                setattr(rec, f, data[f])
                updated_any = True

        if not updated_any and not created:
            # 未提供任何可更新字段且记录已存在
            return error(error_codes.ERR_PARAMETERS_INVALID, '未提供任何阈值字段')

        db.session.commit()
        result = rec.to_dict()
        result['line_name'] = line.name
        result['created'] = created
        return success(result, '阈值已保存')
    except Exception as e:
        db.session.rollback()
        return error(error_codes.ERR_UNKNOWN, str(e))


# ==================== 生产数据管理API ====================

@bp.route('/v1/smt/prod_data/summary', methods=['GET'])
def get_prod_data():
    """统计近30天各工序的通过/预警/红色告警订单数。
    - 时间范围：以 aoi_end_time 近30天
    - 档位：根据 use_qty 映射为 50/100/300/500/700
    - 阈值：来自 smt_line_thresholds（按线别与档位）
    - 产能计算（产能 = 产量 / 时间，单位：个/秒，产能越高越好）：
      * 丝印产能：steel_qty / (spi_begin_time - steel_date)（越低越差）
      * SPI产能：spi_total / (spi_end_time - spi_begin_time)（越低越差）
      * SMT产能：smt_total / (smt_end_time - smt_begin_time)（越低越差）
      * AOI产能：aoi_total / (aoi_end_time - aoi_begin_time)（越低越差）
      * SPI故障率：失败率（%）= (spi_fails / spi_total) * 100（越高越差）
      * AOI故障率：失败率（%）= (aoi_fails / aoi_total) * 100（越高越差）
    返回各环节饼图所需的 pass/yellow/red 数量。
    """
    try:
        now = datetime.utcnow()
        since = now - timedelta(days=30)

        # 预加载线别 -> line_id、阈值映射（order_type -> thresholds dict）
        lines = SMTLine.query.all()
        name_to_line = {ln.name: ln for ln in lines}
        line_to_thresholds = {}
        for ln in lines:
            ths = {}
            for t in ln.thresholds.all():
                ths[t.order_type] = t
            line_to_thresholds[ln.id] = ths

        # 统计容器
        def bucket():
            return {'pass': 0, 'yellow': 0, 'red': 0}

        stats = {
            'silkscreen': bucket(),
            'spi': bucket(),
            'spi_fail': bucket(),
            'smt': bucket(),
            'aoi': bucket(),
            'aoi_fail': bucket()
        }

        def map_use_qty_to_order_type(use_qty: int):
            if use_qty is None:
                return None
            if use_qty <= 50:
                return 50
            if use_qty <= 100:
                return 100
            if use_qty <= 300:
                return 300
            if use_qty <= 500:
                return 500
            return 700

        # 仅取 30 天内（以 aoi_end_time 判定）的记录；为兼容缺少主键列的历史表，这里用原生SQL选择所需字段
        records = db.session.execute(
            text(
                """
                SELECT prod_no, item_no, prod_qty, thread_no, finish_qty, missing_rate,
                       end_date, steel_date, steel_qty,
                       spi_total, spi_begin_time, spi_end_time, spi_fails,
                       smt_total, smt_begin_time, smt_end_time,
                       aoi_total, aoi_begin_time, aoi_end_time, aoi_fails,
                       record_sync_time, plan_created_time, use_qty, plan_seq, board_qty
                FROM prod_data
                WHERE aoi_end_time IS NOT NULL AND aoi_end_time >= :since
                """
            ),
            {"since": since}
        ).mappings().all()

        def pct(numer, denom):
            if not denom:
                return None
            try:
                return (numer or 0) * 100.0 / float(denom)
            except Exception:
                return None

        def calc_prod_capacity(begin_time, end_time, quantity):
            """计算产能（个/秒）= 产量 / 时间，产能越高越好"""
            if not begin_time or not end_time or not quantity or quantity == 0:
                return None
            try:
                begin_dt = begin_time if isinstance(begin_time, datetime) else datetime.fromisoformat(str(begin_time))
                end_dt = end_time if isinstance(end_time, datetime) else datetime.fromisoformat(str(end_time))
                time_diff_seconds = (end_dt - begin_dt).total_seconds()
                if time_diff_seconds <= 0:
                    return None
                return float(quantity) / time_diff_seconds  # 个/秒
            except Exception:
                return None

        def apply_prod_rate(step_key: str, rate_value: float, th):
            # 产能判断：产能越高越好，所以越低越差（< red_th → red）
            if rate_value is None:
                # 缺数据时，默认归为pass（保证所有记录都被统计）
                stats[step_key]['pass'] += 1
                return
            if th is None:
                # 缺阈值时，默认归为pass（避免数据丢失）
                stats[step_key]['pass'] += 1
                return
            red_key = f'{step_key}_prod_rate_red'
            yellow_key = f'{step_key}_prod_rate_yellow'
            red_th = getattr(th, red_key, None)
            yellow_th = getattr(th, yellow_key, None)
            if red_th is None or yellow_th is None:
                # 阈值字段为空，默认归为pass
                stats[step_key]['pass'] += 1
                return
            # 产能模式：越低越差（产能低于红色阈值 → red）
            if rate_value < red_th:
                stats[step_key]['red'] += 1
            elif rate_value < yellow_th:
                stats[step_key]['yellow'] += 1
            else:
                stats[step_key]['pass'] += 1

        def apply_fail_rate(step_key: str, target_bucket: str, rate_value: float, th):
            # 失败率：高于等于红阈值=red；高于等于黄阈值=yellow；否则pass
            if rate_value is None:
                # 缺数据时，默认归为pass（保证所有记录都被统计）
                stats[target_bucket]['pass'] += 1
                return
            if th is None:
                # 缺阈值时，默认归为pass
                stats[target_bucket]['pass'] += 1
                return
            red_key = f'{step_key}_fail_rate_red'
            yellow_key = f'{step_key}_fail_rate_yellow'
            red_th = getattr(th, red_key, None)
            yellow_th = getattr(th, yellow_key, None)
            if red_th is None or yellow_th is None:
                # 阈值字段为空，默认归为pass
                stats[target_bucket]['pass'] += 1
                return
            if rate_value >= red_th:
                stats[target_bucket]['red'] += 1
            elif rate_value >= yellow_th:
                stats[target_bucket]['yellow'] += 1
            else:
                stats[target_bucket]['pass'] += 1

        for r in records:
            # 找阈值
            thread_no = r.get('thread_no') or ''
            line = name_to_line.get(thread_no) if thread_no else None
            order_type = map_use_qty_to_order_type(r.get('use_qty'))
            th = None
            if line and order_type:
                th = line_to_thresholds.get(line.id, {}).get(order_type)

            # 各环节产能计算（产能 = 产量 / 时间，单位：个/秒）
            # 丝印产能：steel_qty / (spi_begin_time - steel_date)（个/秒）
            silkscreen_rate = calc_prod_capacity(r.get('steel_date'), r.get('spi_begin_time'), r.get('steel_qty'))
            # SPI产能：spi_total / (spi_end_time - spi_begin_time)（个/秒）
            spi_rate = calc_prod_capacity(r.get('spi_begin_time'), r.get('spi_end_time'), r.get('spi_total'))
            # SMT产能：smt_total / (smt_end_time - smt_begin_time)（个/秒）
            smt_rate = calc_prod_capacity(r.get('smt_begin_time'), r.get('smt_end_time'), r.get('smt_total'))
            # AOI产能：aoi_total / (aoi_end_time - aoi_begin_time)（个/秒）
            aoi_rate = calc_prod_capacity(r.get('aoi_begin_time'), r.get('aoi_end_time'), r.get('aoi_total'))

            # 失败率（以各自 total 为基数）
            spi_fail = pct(r.get('spi_fails'), r.get('spi_total'))
            aoi_fail = pct(r.get('aoi_fails'), r.get('aoi_total'))

            apply_prod_rate('silkscreen', silkscreen_rate, th)  # 丝印产能（个/秒）
            apply_prod_rate('spi', spi_rate, th)  # SPI产能（个/秒）
            apply_fail_rate('spi', 'spi_fail', spi_fail, th)
            apply_prod_rate('smt', smt_rate, th)  # SMT产能（个/秒）
            apply_prod_rate('aoi', aoi_rate, th)  # AOI产能（个/秒）
            apply_fail_rate('aoi', 'aoi_fail', aoi_fail, th)

        # 兼容前端：额外返回 Yellow/Red 总订单数（与图例文案）
        def summarize(d):
            return {
                'pass': d['pass'],
                'yellow': d['yellow'],
                'red': d['red'],
                'yellow_alert_orders': d['yellow'],
                'red_alert_orders': d['red']
            }

        total_records = len(records)
        result = {
            'silkscreen': summarize(stats['silkscreen']),
            'spi': summarize(stats['spi']),
            'spi_fail': summarize(stats['spi_fail']),
            'smt': summarize(stats['smt']),
            'aoi': summarize(stats['aoi']),
            'aoi_fail': summarize(stats['aoi_fail']),
            'total_records': total_records  # 调试用：实际查询到的记录数
        }

        return success(result, '统计成功')
        
    except Exception as e:
        return error(error_codes.ERR_UNKNOWN, str(e))


@bp.route('/v1/smt/prod_data/details', methods=['GET'])
def get_prod_data_details():
    """获取工序详情列表，用于点击统计图后查看具体订单数据。
    支持筛选：step（工序类型）、line_name（线别）、order_type（档位）、days（时间范围）
    """
    try:
        step = request.args.get('step', '').strip()  # silkscreen, spi, spi_fail, smt, aoi, aoi_fail
        line_name = request.args.get('line_name', type=str)
        order_type = request.args.get('order_type', type=int)  # 50, 100, 300, 500, 700
        days = request.args.get('days', 30, type=int)
        
        if not step:
            return error(error_codes.ERR_PARAMETERS_INVALID, 'step 参数不能为空（silkscreen/spi/spi_fail/smt/aoi/aoi_fail）')
        
        allowed_steps = {'silkscreen', 'spi', 'spi_fail', 'smt', 'aoi', 'aoi_fail'}
        if step not in allowed_steps:
            return error(error_codes.ERR_PARAMETER_VALUE_INVALID, f'step 仅支持: {", ".join(allowed_steps)}')
        
        since = datetime.utcnow() - timedelta(days=days)
        
        # 预加载线别和阈值
        lines = SMTLine.query.all()
        name_to_line = {ln.name: ln for ln in lines}
        line_to_thresholds = {}
        for ln in lines:
            ths = {}
            for t in ln.thresholds.all():
                ths[t.order_type] = t
            line_to_thresholds[ln.id] = ths
        
        # 查询生产数据
        query_sql = """
            SELECT prod_no, item_no, prod_qty, thread_no, finish_qty, missing_rate,
                   end_date, steel_date, steel_qty,
                   spi_total, spi_begin_time, spi_end_time, spi_fails,
                   smt_total, smt_begin_time, smt_end_time,
                   aoi_total, aoi_begin_time, aoi_end_time, aoi_fails,
                   record_sync_time, plan_created_time, use_qty, plan_seq, board_qty
            FROM prod_data
            WHERE aoi_end_time IS NOT NULL AND aoi_end_time >= :since
            ORDER BY use_qty DESC
        """
        params = {"since": since}
        
        if line_name:
            query_sql += " AND thread_no = :line_name"
            params["line_name"] = line_name
        
        # 先查询所有记录
        all_records = db.session.execute(text(query_sql), params).mappings().all()
        
        def map_use_qty_to_order_type(use_qty: int):
            if use_qty is None:
                return None
            if use_qty <= 50:
                return 50
            if use_qty <= 100:
                return 100
            if use_qty <= 300:
                return 300
            if use_qty <= 500:
                return 500
            return 700
        
        def pct(numer, denom):
            if not denom:
                return None
            try:
                return (numer or 0) * 100.0 / float(denom)
            except Exception:
                return None
        
        def calc_prod_capacity(begin_time, end_time, quantity):
            """计算产能（个/秒）= 产量 / 时间，产能越高越好"""
            if not begin_time or not end_time or not quantity or quantity == 0:
                return None
            try:
                begin_dt = begin_time if isinstance(begin_time, datetime) else datetime.fromisoformat(str(begin_time))
                end_dt = end_time if isinstance(end_time, datetime) else datetime.fromisoformat(str(end_time))
                time_diff_seconds = (end_dt - begin_dt).total_seconds()
                if time_diff_seconds <= 0:
                    return None
                return float(quantity) / time_diff_seconds  # 个/秒
            except Exception:
                return None
        
        def get_status(value, yellow_th, red_th, is_fail_rate=False, is_capacity=False):
            """计算告警状态"""
            if value is None or yellow_th is None or red_th is None:
                return 'green'  # 数据缺失默认绿色
            
            if is_fail_rate:
                # 失败率：>= 红阈值 → red, >= 黄阈值 → yellow, 否则 green
                if value >= red_th:
                    return 'red'
                elif value >= yellow_th:
                    return 'yellow'
                else:
                    return 'green'
            elif is_capacity:
                # 产能：< 红阈值 → red, < 黄阈值 → yellow, 否则 green（产能越高越好）
                if value < red_th:
                    return 'red'
                elif value < yellow_th:
                    return 'yellow'
                else:
                    return 'green'
            else:
                # 默认：不应该到这里
                return 'green'
        
        # 处理每条记录
        details = []
        for r in all_records:
            thread_no = r.get('thread_no') or ''
            line = name_to_line.get(thread_no) if thread_no else None
            use_qty = r.get('use_qty')
            mapped_order_type = map_use_qty_to_order_type(use_qty)
            
            # 如果指定了order_type筛选，需要匹配
            if order_type and mapped_order_type != order_type:
                continue
            
            th = None
            if line and mapped_order_type:
                th = line_to_thresholds.get(line.id, {}).get(mapped_order_type)
            
            prod_qty = r.get('prod_qty') or 0
            
            # 根据step计算实际值和状态
            actual_value = None
            yellow_th = None
            red_th = None
            status = 'green'
            
            if step == 'silkscreen':
                # 丝印产能：steel_qty / (spi_begin_time - steel_date)（个/秒）
                actual_value = calc_prod_capacity(r.get('steel_date'), r.get('spi_begin_time'), r.get('steel_qty'))
                if th:
                    yellow_th = th.silkscreen_prod_rate_yellow
                    red_th = th.silkscreen_prod_rate_red
                status = get_status(actual_value, yellow_th, red_th, is_capacity=True)
            elif step == 'spi':
                # SPI产能：spi_total / (spi_end_time - spi_begin_time)（个/秒）
                actual_value = calc_prod_capacity(r.get('spi_begin_time'), r.get('spi_end_time'), r.get('spi_total'))
                if th:
                    yellow_th = th.spi_prod_rate_yellow
                    red_th = th.spi_prod_rate_red
                status = get_status(actual_value, yellow_th, red_th, is_capacity=True)
            elif step == 'spi_fail':
                # SPI故障率：(spi_fails / spi_total) * 100（%）
                actual_value = pct(r.get('spi_fails'), r.get('spi_total'))
                if th:
                    yellow_th = th.spi_fail_rate_yellow
                    red_th = th.spi_fail_rate_red
                status = get_status(actual_value, yellow_th, red_th, is_fail_rate=True)
            elif step == 'smt':
                # SMT产能：smt_total / (smt_end_time - smt_begin_time)（个/秒）
                actual_value = calc_prod_capacity(r.get('smt_begin_time'), r.get('smt_end_time'), r.get('smt_total'))
                if th:
                    yellow_th = th.smt_prod_rate_yellow
                    red_th = th.smt_prod_rate_red
                status = get_status(actual_value, yellow_th, red_th, is_capacity=True)
            elif step == 'aoi':
                # AOI产能：aoi_total / (aoi_end_time - aoi_begin_time)（个/秒）
                actual_value = calc_prod_capacity(r.get('aoi_begin_time'), r.get('aoi_end_time'), r.get('aoi_total'))
                if th:
                    yellow_th = th.aoi_prod_rate_yellow
                    red_th = th.aoi_prod_rate_red
                status = get_status(actual_value, yellow_th, red_th, is_capacity=True)
            elif step == 'aoi_fail':
                # AOI故障率：(aoi_fails / aoi_total) * 100（%）
                actual_value = pct(r.get('aoi_fails'), r.get('aoi_total'))
                if th:
                    yellow_th = th.aoi_fail_rate_yellow
                    red_th = th.aoi_fail_rate_red
                status = get_status(actual_value, yellow_th, red_th, is_fail_rate=True)
            
            details.append({
                'order_name': r.get('prod_no') or f"Order {r.get('plan_seq', 'N/A')}",
                'order_type': mapped_order_type,
                'line_name': thread_no or 'N/A',
                'yellow_threshold': round(yellow_th, 2) if yellow_th is not None else None,
                'red_threshold': round(red_th, 2) if red_th is not None else None,
                'actual_value': round(actual_value, 2) if actual_value is not None else None,
                'alert': status,
                'prod_qty': prod_qty,
                'record_sync_time': r.get('record_sync_time').isoformat() if r.get('record_sync_time') else None
            })
        
        return success({
            'details': details,
            'total': len(details)
        }, '查询成功')
        
    except Exception as e:
        return error(error_codes.ERR_UNKNOWN, str(e))


@bp.route('/v1/smt/alerts/summary', methods=['GET'])
def get_alerts_summary():
    """从smt_order_alerts汇总统计，支持按线别名称筛选，默认近30天。"""
    try:
        days = request.args.get('days', 30, type=int)
        line_name = request.args.get('line_name', type=str)
        since = datetime.utcnow() - timedelta(days=days)

        base_sql = (
            "SELECT silkscreen_status, spi_status, spi_fail_status, smt_status, aoi_status, aoi_fail_status "
            "FROM smt_order_alerts WHERE aoi_end_time IS NOT NULL AND aoi_end_time >= :since"
        )
        params = {"since": since}
        if line_name:
            base_sql += " AND line_name = :line_name"
            params["line_name"] = line_name

        rows = db.session.execute(text(base_sql), params).mappings().all()

        def bucket():
            return {'pass': 0, 'yellow': 0, 'red': 0}

        stats = {
            'silkscreen': bucket(),
            'spi': bucket(),
            'spi_fail': bucket(),
            'smt': bucket(),
            'aoi': bucket(),
            'aoi_fail': bucket()
        }

        def add(stat_key, status_value):
            if status_value in ('pass', 'yellow', 'red'):
                stats[stat_key][status_value] += 1

        for r in rows:
            add('silkscreen', r.get('silkscreen_status'))
            add('spi', r.get('spi_status'))
            add('spi_fail', r.get('spi_fail_status'))
            add('smt', r.get('smt_status'))
            add('aoi', r.get('aoi_status'))
            add('aoi_fail', r.get('aoi_fail_status'))

        def summarize(d):
            return {
                'pass': d['pass'],
                'yellow': d['yellow'],
                'red': d['red'],
                'yellow_alert_orders': d['yellow'],
                'red_alert_orders': d['red']
            }

        return success({
            'silkscreen': summarize(stats['silkscreen']),
            'spi': summarize(stats['spi']),
            'spi_fail': summarize(stats['spi_fail']),
            'smt': summarize(stats['smt']),
            'aoi': summarize(stats['aoi']),
            'aoi_fail': summarize(stats['aoi_fail'])
        }, '查询成功')
    except Exception as e:
        return error(error_codes.ERR_UNKNOWN, str(e))


@bp.route('/v1/smt/alerts/recompute', methods=['POST'])
def recompute_alerts_api():
    """手动触发基于当前阈值的告警重算。
    参数：line_id 或 line_name（二选一，可都不传表示全部）、order_type（可选：50/100/300/500/700）、days（可选，默认90）
    """
    try:
        data = request.get_json() or {}
        line_id = data.get('line_id')
        line_name = data.get('line_name')
        order_type = data.get('order_type')
        days = data.get('days', 90)

        resolved_line_id = None
        if line_id is not None:
            resolved_line_id = int(line_id)
        elif line_name:
            ln = SMTLine.query.filter_by(name=line_name).first()
            if not ln:
                return error(error_codes.ERR_RESOURCE_NOT_FOUND, '线别不存在')
            resolved_line_id = ln.id

        resolved_order_type = None
        if order_type is not None:
            try:
                resolved_order_type = int(order_type)
            except Exception:
                return error(error_codes.ERR_PARAMETER_VALUE_INVALID, 'order_type 无效')

        since = datetime.utcnow() - timedelta(days=int(days))

        db.session.execute(
            text('SELECT recompute_alerts_for_threshold(:line_id, :order_type, :since)')
            , { 'line_id': resolved_line_id, 'order_type': resolved_order_type, 'since': since }
        )
        db.session.commit()

        return success({'line_id': resolved_line_id, 'order_type': resolved_order_type, 'since': since.isoformat()}, '已触发重算')
    except Exception as e:
        db.session.rollback()
        return error(error_codes.ERR_UNKNOWN, str(e))
