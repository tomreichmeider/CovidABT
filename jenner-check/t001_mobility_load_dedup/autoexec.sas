/* cap input rows for the captured run */
options obs=100;

/* a few sample rows standing in for the mobility CSV that lives outside the repo */
filename cov_mob temp;
data _null_;
  file cov_mob;
  put 'state,county,category,page,change,changecalc,date,value,combined_key';
  put 'New York,Kings,Retail/Recreation,1,-10,-0.10,2020-03-01,0.9000,"Kings, New York, US"';
  put 'New York,Kings,Transit/Stations,2,-20,-0.20,2020-03-01,0.8000,"Kings, New York, US"';
  put 'New York,Kings,Retail/Recreation,1,-10,-0.10,2020-03-01,0.9000,"Kings, New York, US"';
  put 'New York,Kings,Retail/Recreation,1,-15,-0.15,2020-03-02,0.8500,"Kings, New York, US"';
  put 'New York,Kings,Transit/Stations,2,-25,-0.25,2020-03-02,0.7500,"Kings, New York, US"';
  put 'Ohio,Franklin,Retail/Recreation,1,5,0.05,2020-03-01,1.0500,"Franklin, Ohio, US"';
  put 'Ohio,Franklin,Transit/Stations,2,-5,-0.05,2020-03-01,0.9500,"Franklin, Ohio, US"';
run;
