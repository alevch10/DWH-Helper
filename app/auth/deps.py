from secrets import compare_digest

import httpx
import jwt

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPBearer

from .schemas import User
from app.config.settings import settings
from app.config.logger import get_logger

logger = get_logger(__name__)
oauth2_scheme = HTTPBearer()


def is_pipeline_token(request: Request, supplied: str) -> bool:
    """Отдельно отмеченные сервисные запросы никогда не проверяем через OAuth."""
    expected = settings.zammadai.service_token
    if expected and compare_digest(supplied.encode(), expected.encode()):
        return True
    if request is not None and request.headers.get("X-DWH-Auth") == "service":
        if not expected:
            raise HTTPException(503, "ZAMMADAI_SERVICE_TOKEN is not configured")
        raise HTTPException(401, "Invalid Zammad AI service token")
    return False


async def get_current_user(
    request: Request, credentials=Depends(oauth2_scheme)
) -> User:
    oauth_token = credentials.credentials

    async with httpx.AsyncClient() as client:
        resp = await client.get(
            "https://login.yandex.ru/info",
            params={
                "format": "jwt",
            },
            headers={"Authorization": f"OAuth {oauth_token}"},
            timeout=10,
        )

        if resp.status_code != 200:
            raise HTTPException(status_code=401, detail=f"Yandex error: {resp.text}")

        jwt_token = resp.text.strip()

    try:
        payload = jwt.decode(
            jwt_token,
            settings.yandex.client_secret,
            algorithms=["HS256"],
            options={
                "require": ["exp", "iat"],
                "verify_exp": True,
            },
        )
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="JWT expired")
    except jwt.InvalidSignatureError:
        raise HTTPException(status_code=401, detail="Invalid JWT signature")
    except jwt.InvalidTokenError as e:
        raise HTTPException(status_code=401, detail=f"Invalid JWT: {str(e)}")

    login = payload.get("login")
    if not login:
        raise HTTPException(status_code=401, detail="No login in token")

    if login in settings.get_write_access_list():
        return User(login=login, access="write")
    if login in settings.get_read_access_list():
        return User(login=login, access="read")

    raise HTTPException(status_code=403, detail="Access denied")


def require_write(user: User = Depends(get_current_user)):
    if user.access != "write":
        raise HTTPException(status_code=403, detail="Write access required")
    return user


def require_read(user: User = Depends(get_current_user)):
    return user
