CXX ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -pthread
CPPFLAGS ?=
LDFLAGS ?=
LDLIBS ?=

BIN := bin

all: $(BIN)/broker $(BIN)/archive $(BIN)/client

$(BIN):
	mkdir -p $@

$(BIN)/%.o: %.cpp | $(BIN)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -MMD -MP -c $< -o $@

$(BIN)/broker: $(BIN)/broker.o $(BIN)/common.o $(BIN)/archive_link.o
	$(CXX) $(CXXFLAGS) $(LDFLAGS) $^ $(LDLIBS) -o $@

$(BIN)/archive: $(BIN)/archive.o $(BIN)/common.o
	$(CXX) $(CXXFLAGS) $(LDFLAGS) $^ $(LDLIBS) -o $@

$(BIN)/client: $(BIN)/client.o $(BIN)/load.o $(BIN)/common.o
	$(CXX) $(CXXFLAGS) $(LDFLAGS) $^ $(LDLIBS) -o $@

clean:
	rm -rf $(BIN)

-include $(wildcard $(BIN)/*.d)

.PHONY: all clean
