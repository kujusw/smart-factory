from flask import jsonify

# 错误代码定义
ERR_SUCCESS = {'code': 100001, 'http_code': 200, 'message': 'OK'}
ERR_UNKNOWN = {'code': 100002, 'http_code': 500, 'message': 'Internal server error'}
ERR_INVALID_JSON = {'code': 100003, 'http_code': 500, 'message': 'Parameters is not valid JSON'}
ERR_PARAMETERS_INVALID = {'code': 100004, 'http_code': 400, 'message': 'Parameters invalid'}
ERR_PARAMETER_VALUE_INVALID = {'code': 100005, 'http_code': 400, 'message': 'Parameter value invalid'}
ERR_PAGE_NOT_FOUND = {'code': 100006, 'http_code': 404, 'message': 'Page not found'}
ERR_TOKEN_INVALID = {'code': 100007, 'http_code': 401, 'message': 'Token invalid'}
ERR_RESOURCE_NOT_FOUND = {'code': 100008, 'http_code': 404, 'message': 'Resource not found'}
ERR_DATABASE = {'code': 100101, 'http_code': 500, 'message': 'Database error'}
ERR_TOKEN_EXPIRED = {'code': 100201, 'http_code': 401, 'message': 'Token expired'}
ERR_PASSWORD_INCORRECT = {'code': 100202, 'http_code': 401, 'message': 'Password was incorrect'}
ERR_PERMISSION_DENIED = {'code': 100203, 'http_code': 403, 'message': 'Permission denied'}
ERR_INVALID_AUTH_HEADER = {'code': 100204, 'http_code': 401, 'message': 'Invalid authorization header'}
ERR_MISSING_HEADER = {'code': 100205, 'http_code': 401, 'message': 'The Authorization header was empty'}
ERR_USER_ALREADY_EXIST = {'code': 110001, 'http_code': 400, 'message': 'User already exist'}
ERR_EMAIL_ALREADY_REGISTERED = {'code': 110002, 'http_code': 400, 'message': 'Email already registered'}
ERR_INVALID_EMAIL_FORMAT = {'code': 110003, 'http_code': 400, 'message': 'Invalid email format'}
ERR_PASSWORD_INVALID = {'code': 110004, 'http_code': 400, 'message': 'Password invalid'}
ERR_USER_NOT_FOUND = {'code': 110005, 'http_code': 404, 'message': 'User not found'}
ERR_ROLE_ALREADY_EXIST = {'code': 110101, 'http_code': 400, 'message': 'Role already exist'}
ERR_LOCATION_ALREADY_EXIST = {'code': 110201, 'http_code': 400, 'message': 'Location already exist'}

def success(data=None, message=ERR_SUCCESS['message']):
    """成功响应"""
    response = {
        'code': ERR_SUCCESS['code'],
        'message': message
    }
    if data is not None:
        response['data'] = data
    return jsonify(response), ERR_SUCCESS['http_code']

def error(error_info, error=None):
    """错误响应"""
    response = {
        'code': error_info['code'],
        'message': error_info['message']
    }
    if error is not None:
        response['error'] = error
    return jsonify(response), error_info['http_code']
