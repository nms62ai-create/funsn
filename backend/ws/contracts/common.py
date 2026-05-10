def build_response(resp_type: str, resp_data: dict, request_id: str = "") -> dict:
    response = {"type": resp_type, "data": resp_data}
    if request_id:
        response["request_id"] = request_id
    return response


def build_error_response(message: str, request_id: str = "") -> dict:
    return build_response("error", {"message": message}, request_id=request_id)
