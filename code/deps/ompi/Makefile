# dummy makefile to unpack, configure, build, and install openmpi

# the if command makes a failure in the shell script propagate to Make
%:
	$(if $(shell ./ompi_build.sh $@ 1>&2 && echo ok), ,$(error build failed))

clean:
	rm -rf openmpi-5.0.5
