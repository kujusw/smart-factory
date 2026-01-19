'''
错误代码说明：100101
10: 服务。
01: 某个服务下的某个模块。
01: 模块下的错误码序号，每个模块可以注册100个错误。

HTTP Code:
200 - 表示请求成功执行。
400 - 表示客户端出问题。
401 - 表示认证失败。
404 - 表示资源找不到，这里的资源可以是URL或者RESTful资源。
500 - 表示服务端出问题。
'''

# 成功
ERR_SUCCESS = {'code': 100001, 'http_code': 200, 'message': 'OK'}

# 通用 - 基本错误
ERR_UNKNOWN = {'code': 100002, 'http_code': 500, 'message': 'Internal server error'}
ERR_INVALID_JSON = {'code': 100003, 'http_code': 500, 'message': 'Parameters is not valid JSON'}
ERR_PARAMETERS_INVALID = {'code': 100004, 'http_code': 400, 'message': 'Parameters invalid'}
ERR_PARAMETER_VALUE_INVALID = {'code': 100005, 'http_code': 400, 'message': 'Parameter value invalid'}
ERR_PAGE_NOT_FOUND = {'code': 100006, 'http_code': 404, 'message': 'Page not found'}
ERR_TOKEN_INVALID = {'code': 100007, 'http_code': 401, 'message': 'Token invalid'}
ERR_RESOURCE_NOT_FOUND = {'code': 100008, 'http_code': 404, 'message': 'Resource not found'}

# 通用 - 数据库错误
ERR_DATABASE = {'code': 100101, 'http_code': 500, 'message': 'Database error'}

# 通用 - 认证授权类错误
ERR_TOKEN_EXPIRED = {'code': 100201, 'http_code': 401, 'message': 'Token expired'}
ERR_PASSWORD_INCORRECT = {'code': 100202, 'http_code': 401, 'message': 'Password was incorrect'}
ERR_PERMISSION_DENIED = {'code': 100203, 'http_code': 403, 'message': 'Permission denied'}
ERR_INVALID_AUTH_HEADER = {'code': 100204, 'http_code': 401, 'message': 'Invalid authorization header'}
ERR_MISSING_HEADER = {'code': 100205, 'http_code': 401, 'message': 'The Authorization header was empty'}

# 用户模块错误
ERR_USER_ALREADY_EXIST = {'code': 110001, 'http_code': 400, 'message': 'User already exist'}
ERR_EMAIL_ALREADY_REGISTERED = {'code': 110002, 'http_code': 400, 'message': 'Email already registered'}
ERR_INVALID_EMAIL_FORMAT = {'code': 110003, 'http_code': 400, 'message': 'Invalid email format'}
ERR_PASSWORD_INVALID = {'code': 110004, 'http_code': 400, 'message': 'Password invalid'}
ERR_USER_NOT_FOUND = {'code': 110005, 'http_code': 404, 'message': 'User not found'}

# 角色模块错误
ERR_ROLE_ALREADY_EXIST = {'code': 110101, 'http_code': 400, 'message': 'Role already exist'}

# 位置模块错误
ERR_LOCATION_ALREADY_EXIST = {'code': 110201, 'http_code': 400, 'message': 'Location already exist'}
