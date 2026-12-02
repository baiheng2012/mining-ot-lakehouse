# Tag Mapping

69 raw tags from 3 sites are mapped to standardized tags. Mapping coverage is asserted to be 100 percent by `build_reference.py`.

| Site | Raw tag | Standard tag | Raw unit | Canonical unit | Conversion |
|---|---|---|---|---|---|
| SUD | `SUD.CRU01.TMP` | `SUD-CRU01.BEARING_TEMP` | degC | degC | none |
| SUD | `SUD.CRU01.PWR` | `SUD-CRU01.MOTOR_POWER` | kW | kW | none |
| SUD | `SUD.CRU01.OIL` | `SUD-CRU01.OIL_PRESSURE` | kPa | kPa | none |
| SUD | `SUD.CRU01.VIB` | `SUD-CRU01.VIBRATION` | mm/s | mm/s | none |
| SUD | `SUD.CRU02.TMP` | `SUD-CRU02.BEARING_TEMP` | degC | degC | none |
| SUD | `SUD.CRU02.PWR` | `SUD-CRU02.MOTOR_POWER` | kW | kW | none |
| SUD | `SUD.CRU02.OIL` | `SUD-CRU02.OIL_PRESSURE` | kPa | kPa | none |
| SUD | `SUD.CRU02.VIB` | `SUD-CRU02.VIBRATION` | mm/s | mm/s | none |
| SUD | `SUD.FAN01.AIR` | `SUD-FAN01.AIRFLOW` | m3/s | m3/s | none |
| SUD | `SUD.FAN01.TMP` | `SUD-FAN01.BEARING_TEMP` | degC | degC | none |
| SUD | `SUD.FAN01.CUR` | `SUD-FAN01.MOTOR_CURRENT` | A | A | none |
| SUD | `SUD.FAN01.VIB` | `SUD-FAN01.VIBRATION` | mm/s | mm/s | none |
| SUD | `SUD.FAN02.AIR` | `SUD-FAN02.AIRFLOW` | m3/s | m3/s | none |
| SUD | `SUD.FAN02.TMP` | `SUD-FAN02.BEARING_TEMP` | degC | degC | none |
| SUD | `SUD.FAN02.CUR` | `SUD-FAN02.MOTOR_CURRENT` | A | A | none |
| SUD | `SUD.FAN02.VIB` | `SUD-FAN02.VIBRATION` | mm/s | mm/s | none |
| SUD | `SUD.PMP01.TMP` | `SUD-PMP01.BEARING_TEMP` | degC | degC | none |
| SUD | `SUD.PMP01.PRS` | `SUD-PMP01.DISCHARGE_PRESSURE` | kPa | kPa | none |
| SUD | `SUD.PMP01.FLW` | `SUD-PMP01.FLOW` | m3/h | m3/h | none |
| SUD | `SUD.PMP01.CUR` | `SUD-PMP01.MOTOR_CURRENT` | A | A | none |
| SUD | `SUD.PMP01.VIB` | `SUD-PMP01.VIBRATION` | mm/s | mm/s | none |
| SUD | `SUD.PMP02.TMP` | `SUD-PMP02.BEARING_TEMP` | degC | degC | none |
| SUD | `SUD.PMP02.PRS` | `SUD-PMP02.DISCHARGE_PRESSURE` | kPa | kPa | none |
| SUD | `SUD.PMP02.FLW` | `SUD-PMP02.FLOW` | m3/h | m3/h | none |
| SUD | `SUD.PMP02.CUR` | `SUD-PMP02.MOTOR_CURRENT` | A | A | none |
| SUD | `SUD.PMP02.VIB` | `SUD-PMP02.VIBRATION` | mm/s | mm/s | none |
| THO | `THO_CRU01_BearingTemp` | `THO-CRU01.BEARING_TEMP` | degF | degC | x * 0.555556 + -17.7778 |
| THO | `THO_CRU01_MotorPower` | `THO-CRU01.MOTOR_POWER` | kW | kW | none |
| THO | `THO_CRU01_OilPressure` | `THO-CRU01.OIL_PRESSURE` | kPa | kPa | none |
| THO | `THO_CRU01_Vibration` | `THO-CRU01.VIBRATION` | mm/s | mm/s | none |
| THO | `THO_CRU02_BearingTemp` | `THO-CRU02.BEARING_TEMP` | degF | degC | x * 0.555556 + -17.7778 |
| THO | `THO_CRU02_MotorPower` | `THO-CRU02.MOTOR_POWER` | kW | kW | none |
| THO | `THO_CRU02_OilPressure` | `THO-CRU02.OIL_PRESSURE` | kPa | kPa | none |
| THO | `THO_CRU02_Vibration` | `THO-CRU02.VIBRATION` | mm/s | mm/s | none |
| THO | `THO_FAN01_Airflow` | `THO-FAN01.AIRFLOW` | m3/s | m3/s | none |
| THO | `THO_FAN01_BearingTemp` | `THO-FAN01.BEARING_TEMP` | degF | degC | x * 0.555556 + -17.7778 |
| THO | `THO_FAN01_MotorCurrent` | `THO-FAN01.MOTOR_CURRENT` | A | A | none |
| THO | `THO_FAN01_Vibration` | `THO-FAN01.VIBRATION` | mm/s | mm/s | none |
| THO | `THO_FAN02_Airflow` | `THO-FAN02.AIRFLOW` | m3/s | m3/s | none |
| THO | `THO_FAN02_BearingTemp` | `THO-FAN02.BEARING_TEMP` | degF | degC | x * 0.555556 + -17.7778 |
| THO | `THO_FAN02_MotorCurrent` | `THO-FAN02.MOTOR_CURRENT` | A | A | none |
| THO | `THO_FAN02_Vibration` | `THO-FAN02.VIBRATION` | mm/s | mm/s | none |
| THO | `THO_PMP01_BearingTemp` | `THO-PMP01.BEARING_TEMP` | degF | degC | x * 0.555556 + -17.7778 |
| THO | `THO_PMP01_DischargePressure` | `THO-PMP01.DISCHARGE_PRESSURE` | kPa | kPa | none |
| THO | `THO_PMP01_Flow` | `THO-PMP01.FLOW` | m3/h | m3/h | none |
| THO | `THO_PMP01_MotorCurrent` | `THO-PMP01.MOTOR_CURRENT` | A | A | none |
| THO | `THO_PMP01_Vibration` | `THO-PMP01.VIBRATION` | mm/s | mm/s | none |
| VBY | `vby/cru01/tmp` | `VBY-CRU01.BEARING_TEMP` | degC | degC | none |
| VBY | `vby/cru01/pwr` | `VBY-CRU01.MOTOR_POWER` | kW | kW | none |
| VBY | `vby/cru01/oil` | `VBY-CRU01.OIL_PRESSURE` | psi | kPa | x * 6.89476 + 0 |
| VBY | `vby/cru01/vib` | `VBY-CRU01.VIBRATION` | mm/s | mm/s | none |
| VBY | `vby/cru02/tmp` | `VBY-CRU02.BEARING_TEMP` | degC | degC | none |
| VBY | `vby/cru02/pwr` | `VBY-CRU02.MOTOR_POWER` | kW | kW | none |
| VBY | `vby/cru02/oil` | `VBY-CRU02.OIL_PRESSURE` | psi | kPa | x * 6.89476 + 0 |
| VBY | `vby/cru02/vib` | `VBY-CRU02.VIBRATION` | mm/s | mm/s | none |
| VBY | `vby/fan01/air` | `VBY-FAN01.AIRFLOW` | m3/s | m3/s | none |
| VBY | `vby/fan01/tmp` | `VBY-FAN01.BEARING_TEMP` | degC | degC | none |
| VBY | `vby/fan01/cur` | `VBY-FAN01.MOTOR_CURRENT` | A | A | none |
| VBY | `vby/fan01/vib` | `VBY-FAN01.VIBRATION` | mm/s | mm/s | none |
| VBY | `vby/pmp01/tmp` | `VBY-PMP01.BEARING_TEMP` | degC | degC | none |
| VBY | `vby/pmp01/prs` | `VBY-PMP01.DISCHARGE_PRESSURE` | psi | kPa | x * 6.89476 + 0 |
| VBY | `vby/pmp01/flw` | `VBY-PMP01.FLOW` | m3/h | m3/h | none |
| VBY | `vby/pmp01/cur` | `VBY-PMP01.MOTOR_CURRENT` | A | A | none |
| VBY | `vby/pmp01/vib` | `VBY-PMP01.VIBRATION` | mm/s | mm/s | none |
| VBY | `vby/pmp02/tmp` | `VBY-PMP02.BEARING_TEMP` | degC | degC | none |
| VBY | `vby/pmp02/prs` | `VBY-PMP02.DISCHARGE_PRESSURE` | psi | kPa | x * 6.89476 + 0 |
| VBY | `vby/pmp02/flw` | `VBY-PMP02.FLOW` | m3/h | m3/h | none |
| VBY | `vby/pmp02/cur` | `VBY-PMP02.MOTOR_CURRENT` | A | A | none |
| VBY | `vby/pmp02/vib` | `VBY-PMP02.VIBRATION` | mm/s | mm/s | none |
