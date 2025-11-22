

#include <iostream>
#include <syncstream>
#include <thread>
#include <vector>
#include <map>
#include <atomic>
#include <semaphore>
#include <latch>
#include <string>
#include <cassert>

using namespace std;


using Sem = std::counting_semaphore<1000>;


void f(char setName, int idx) {
    std::osyncstream os(std::cout);
    os << "From the set " << setName << " action performed " << idx << "." << '\n';
    os.flush();
}

int main() {
    ios::sync_with_stdio(false);
    cin.tie(nullptr);

    
    const int nt = 5; 

    
    const vector<char> groupNames = { 'a','b','c','d','e','f','g','h','i','j' };

    
    map<char, int> groupSize = {
        {'a',6},{'b',6},{'c',5},{'d',6},
        {'e',4},{'f',7},{'g',8},{'h',6},
        {'i',6},{'j',6}
    };

    
    map<char, vector<char>> successors;
    successors['a'] = { 'i' };
    successors['b'] = { 'e' };
    successors['c'] = { 'g' };
    successors['d'] = { 'i' };
    successors['e'] = { 'f' };
    successors['g'] = { 'h' };
    successors['h'] = { 'f' };
    successors['f'] = { 'i' };
    successors['i'] = { 'j' };
    successors['j'] = {}; 

    
    map<char, int> predCount;
    for (char g : groupNames) predCount[g] = 0;
    for (auto& p : successors) {
        char from = p.first;
        for (char to : p.second) predCount[to]++;
    }

    
    map<char, Sem*> sem;
    for (char g : groupNames) {
        sem[g] = new Sem(0);
    }

   
    map<char, atomic<int>> remaining;
    for (char g : groupNames) remaining[g].store(groupSize[g]);

    
    map<char, atomic<int>> predRemaining;
    for (char g : groupNames) predRemaining[g].store(predCount[g]);

   
    int totalActions = 0;
    for (auto& p : groupSize) totalActions += p.second;

    
    std::latch doneLatch(totalActions);

    
    auto on_group_finished = [&](char group) {
        
        for (char succ : successors[group]) {
            int prev = predRemaining[succ].fetch_sub(1);
            
            if (prev == 1) {
                
                int cnt = groupSize[succ];
                for (int i = 0; i < cnt; ++i) sem[succ]->release();
            }
        }
        };

   
    vector<char> topo = { 'a','b','c','d','e','g','h','f','i','j' };
   
    vector<pair<char, int>> allTasks;
    for (char g : topo) {
        int sz = groupSize[g];
        for (int i = 1; i <= sz; ++i) allTasks.emplace_back(g, i);
    }

    
    vector<vector<pair<char, int>>> tasksPerThread(nt);
    for (size_t i = 0; i < allTasks.size(); ++i) {
        tasksPerThread[i % nt].push_back(allTasks[i]);
    }

    
    {
        std::osyncstream os(std::cout);
        os << "Calculation started." << '\n';
        os.flush();
    }

    
    for (char g : groupNames) {
        if (predRemaining[g].load() == 0) {
            int cnt = groupSize[g];
            for (int i = 0; i < cnt; ++i) sem[g]->release();
        }
    }

    
    vector<thread> workers;
    workers.reserve(nt);

    for (int tid = 0; tid < nt; ++tid) {
        workers.emplace_back([&, tid]() {
            
            for (auto& task : tasksPerThread[tid]) {
                char g = task.first;
                int idx = task.second;

                
                sem[g]->acquire();

                
                f(g, idx);

                
                int prev_rem = remaining[g].fetch_sub(1);
                
                if (prev_rem == 1) {
                    
                    on_group_finished(g);
                }

                
                doneLatch.count_down();
            }
            });
    }

    
    doneLatch.wait();

    
    for (auto& th : workers) if (th.joinable()) th.join();

    
    {
        std::osyncstream os(std::cout);
        os << "Calculation complete." << '\n';
        os.flush();
    }

    
    for (auto& p : sem) delete p.second;

    return 0;
}
