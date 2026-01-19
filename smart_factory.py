#!/usr/bin/env python3
"""
智能工厂主应用入口
"""

import os
from flask import Flask
from app import create_app, db
from app.models import Device, EnergyData, create_hypertable
from flask_migrate import upgrade

app = create_app()

@app.cli.command()
def deploy():
    """运行部署任务"""
    # 创建数据库表
    db.create_all()
    
    # 创建 TimescaleDB 超表
    create_hypertable()

@app.shell_context_processor
def make_shell_context():
    return {'db': db, 'Device': Device, 'EnergyData': EnergyData}

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=True)
