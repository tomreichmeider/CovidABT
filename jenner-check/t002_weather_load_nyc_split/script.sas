data COVID19.cov_wea;
  keep Combined_Key Date LastDate Country_Region Province_State Admin2 Population Confirmed Deaths maxtempF mintempF avgtempF sunHour uvIndex 
  DaytempF DayprecipMM Dayhumidity Daypressure DaypressureInches DayHeatIndexF DayuvIndex NighttempF NightprecipMM Nighthumidity 
  Nightpressure NightpressureInches NightHeatIndexF NightuvIndex;
  infile cov_wea dsd truncover  firstobs=2;                            
  input UID :$10. iso2 :$2. iso3 :$3. code3 :$5. FIPS :$6.  Admin2 :$40. Province_State :$40. Country_Region :$40. 
  Lat :2.8 Long_ :2.8 Combined_Key :$80. Date :yymmdd10. Confirmed :8. Population :8. Deaths :8. Daily_Confirmed :8. Daily_Deaths :8. 
  Daily_Recovered :8. Daily_Active :8. maxtempF :8.2 mintempF :8.2 avgtempF :8.2 totalSnow_cm :8.2 sunHour :8.2 uvIndex :8.2 DaytempF :8.2 
  DaywindspeedMiles :8.2 DayweatherCode :8.2 DayprecipMM :8.2 Dayhumidity :8.2 Daypressure :8.2 DaypressureInches :8.2 DayHeatIndexF :8.2 
  DayDewPointF :8.2 DayWindChillF :8.2 DayFeelsLikeF :8.2 DayuvIndex :8.2 NighttempF :8.2 NightwindspeedMiles :8.2 NightweatherCode :8.2 
  NightprecipMM :8.2 Nighthumidity :8.2 Nightpressure :8.2 NightpressureInches :8.2 NightHeatIndexF :8.2 NightDewPointF :8.2 NightWindChillF :8.2 
  NightFeelsLikeF :8.2 NightuvIndex :8.2;
  format LastDate Date yymmdd10.;
  LastDate = intnx('day',date,-1);
  Combined_Key = upcase(tranwrd(Combined_Key, ", ", ","));
  Combined_Key = upcase(tranwrd(Combined_Key, " ,", ","));
  if Date >= MDY(3,1,2020) AND NOT(Combined_Key IN('QUEENS,NEW YORK,US', 'KINGS,NEW YORK,US', 'BRONX,NEW YORK,US', 'RICHMOND,NEW YORK,US'));
run;

data COVID19.cov_wea;
	set COVID19.cov_wea;
	if upcase(Combined_Key) = 'NEW YORK CITY,NEW YORK,US' then 
    do;
	    do word='New York','Richmond', 'Kings', 'Bronx', 'Queens';
	      Combined_Key = upcase(strip(word)) || ',NEW YORK,US';
		  Admin2 = strip(word);
		  output;
	    end;
    end;
	else output;
run;
