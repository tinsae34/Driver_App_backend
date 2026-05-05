from datetime import datetime
import pytz

def get_forced_local_time():
    addis_tz = pytz.timezone('Africa/Addis_Ababa')
    now_addis = datetime.now(addis_tz)
    return now_addis.replace(tzinfo=None)
