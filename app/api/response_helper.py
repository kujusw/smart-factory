from flask import jsonify
from app.api import error_codes

def success(data=None, message=error_codes.ERR_SUCCESS['message']):
    response = {
        'code': error_codes.ERR_SUCCESS['code'],
        'message': message
    }
    if data is not None:
        response['data'] = data
    return jsonify(response), error_codes.ERR_SUCCESS['http_code']

def error(error_info, error=None):
    response = {
        'code': error_info['code'],
        'message': error_info['message']
    }
    if error is not None:
        response['error'] = error
    return jsonify(response), error_info['http_code']
