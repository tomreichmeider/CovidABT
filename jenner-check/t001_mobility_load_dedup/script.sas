data COVID19.cov_mob;
  keep Combined_Key state county category Date value;
  infile cov_mob dsd truncover  firstobs=2;                            
  input state :$40. county :$40. category :$30. page :8. change :8.2 changecalc :8.10 Date :yymmdd10. value :8.4 Combined_Key :$80.;
  format Date yymmdd10.;
  Combined_Key = upcase(tranwrd(Combined_Key, ", ", ","));
run;

data  COVID19.cov_mob_cal(drop=caregory_tr);
	set COVID19.cov_mob;
	caregory_tr = tranwrd(category, "/", "_");
	category = caregory_tr;
run;

proc sort data=COVID19.cov_mob_cal out=COVID19.cov_mob_cal_dedup NODUPKEY;
   by Combined_Key state county Date category;
run;
